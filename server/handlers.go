package server

import (
	"encoding/json"
	"fmt"
	"log"
	"modul/equipment"
	"modul/types"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

func (a *App) HandleCreateMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	var miners AddMinersDtoRequest

	if err := miners.decodeJsonBodyByType(r.Body); err != nil {
		fmt.Printf(err.Error())
		SendError(w, err, http.StatusBadRequest)
		return
	}

	a.wg3.Add(3)
	go a.AddMiners(types.SmallMiner, miners.SmallMiner, &a.wg3)
	go a.AddMiners(types.NormalMiner, miners.NormalMiner, &a.wg3)
	go a.AddMiners(types.StrongMiner, miners.StrongMiner, &a.wg3)
	a.wg3.Wait()

	minersTotal := a.Company.GetAllMiner()
	dto := AddToSend{
		Message:   "complete create miners",
		AllMiners: int64(len(minersTotal)),
		Miners:    miners,
		At:        fmt.Sprintf("create time: %v", time.Now()),
	}

	b, err := json.MarshalIndent(dto, "", "		")
	if err != nil {
		log.Printf("failed convert json: %v", err)
		SendError(w, err, http.StatusInternalServerError)
		return
	}

	fmt.Printf("%v\n", dto)
	w.WriteHeader(http.StatusCreated)
	w.Write(b)

}

func (a *App) HandleRunMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPatch {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	a.active.Store(true)
	a.startTime = time.Now()

	if len(a.Company.GetAllMiner()) == 0 {
		log.Println(ErrZeroMiners)
		SendError(w, ErrZeroMiners, http.StatusNotFound)
		return
	}

	miningResult, err := a.Miners.MinerPool(
		a.ctx)

	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusBadRequest)
		return
	}

	if miningResult != nil && miningResult.CoinToBalance != nil {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("recovered in coin processor: %v", r)
				}
			}()
			for coin := range miningResult.CoinToBalance {
				a.Company.AddCoin(coin)
			}
		}()
	}

	w.Header().Set("Content-type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "Keep-Alive")
	w.Header().Set("Access-Control-Allow-Origin", "http://localhost:1042")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		log.Println(ErrSSEnotSupported)
		SendError(w, ErrSSEnotSupported, http.StatusInternalServerError)
		return
	}

	a.SendProgressEvent(w, "start", MiningUpdateDto{
		Message:     "Mining started!",
		TotalMiners: int64(len(a.Company.GetAllMiner())),
		TotalCoin:   int64(a.Company.GetTotalCoin()),
		TotalEnergy: int64(a.Company.GetTotalEnergy()),
		StartTime:   a.startTime,
	}, flusher)

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		pause, start, stop, needEnergy := a.Signals.GetChannels()
		select {
		case <-r.Context().Done():
			log.Println("client disconnected")
			a.SendEvent(w, "disconnect", "client disconnected", flusher)
			a.active.Store(false)
			return

		case <-a.ctx.Done():
			log.Println("app ctx cancelling")
			a.active.Store(false)
			return

		case <-stop:
			a.SendEvent(w, "stop", "mining stopped, end work", flusher)
			a.active.Store(false)
			return

		case <-pause:
			if !a.pauseAndWait(w, r, flusher, start, stop) {
				return
			}

		case <-ticker.C:
			if a.Signals.NeedEnergy.Load() {
				a.active.Store(false)
				a.SendEvent(w, "wait", "pause, need energy", flusher)
				gotEnergy := false
				for !gotEnergy {
					select {
					case <-needEnergy:
						a.active.Store(true)
						a.SendEvent(w, "purchase", "energy purchased, mining unpaused", flusher)
						a.Signals.NeedEnergy.Store(false)
						gotEnergy = true
					case <-stop:
						a.SendEvent(w, "stop", "mining stopped, end work", flusher)
						return
					case <-r.Context().Done():
						log.Println("client disconnected")
						a.SendEvent(w, "disconnect", "client disconnected", flusher)
						a.active.Store(false)
						return

					case <-a.ctx.Done():
						log.Println("app ctx cancelling")
						a.active.Store(false)
						return
					case <-pause:
						if !a.pauseAndWait(w, r, flusher, start, stop) {
							return ////////////////////////////
						}
					}
				}
			}
			///
			if a.Equipment.GetStatuses() {
				a.Signals.IsComplete.Store(true)
				completeDto := MiningUpdateDto{
					Message:     "Game completed! All equipment purchased",
					TotalMiners: int64(len(a.Company.GetAllMiner())),
					TotalCoin:   int64(a.Company.GetTotalCoin()),
					TotalEnergy: int64(a.Company.GetTotalEnergy()),
					StartTime:   a.startTime,
					SessionTime: time.Since(a.startTime).String(),
				}

				log.Println(completeDto)
				a.SendProgressEvent(w, "complete", completeDto, flusher)
				return
			}
			dto := MiningUpdateDto{
				Message:     "miners worked",
				TotalMiners: int64(len(a.Company.GetAllMiner())),
				TotalCoin:   int64(a.Company.GetTotalCoin()),
				TotalEnergy: int64(a.Company.GetTotalEnergy()),
				StartTime:   a.startTime,
				SessionTime: time.Since(a.startTime).String(),
			}

			log.Println(dto)
			a.SendProgressEvent(w, "process", dto, flusher)
		}
	}
}

func (a *App) HandleBuyItem(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPatch {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	mtx := sync.RWMutex{}
	mtx.RLock()
	defer mtx.RUnlock()

	item := r.URL.Query().Get("item")
	if item == "" || !a.Equipment.ItemIsTrue(equipment.ItemType(item)) {
		log.Println(equipment.ErrUndefinedItem)
		SendError(w, equipment.ErrUndefinedItem, http.StatusNotFound)
		return
	}

	price, _ := a.Equipment.GetPrice(equipment.ItemType(item))
	status, _ := a.Equipment.GetStatus(equipment.ItemType(item))

	if status {
		log.Println(equipment.ErrItemDone)
		SendError(w, equipment.ErrItemDone, http.StatusConflict)
		return
	}

	if InHistory := a.Equipment.GetItemInHistory(equipment.ItemType(item)); InHistory {
		log.Println(equipment.ErrItemHistoryCreated)
		SendError(w, equipment.ErrItemHistoryCreated, http.StatusConflict)
		return
	}

	if err := a.Equipment.Buyitem(equipment.ItemType(item)); err != nil {
		log.Println(err)
		SendError(w, err, http.StatusBadRequest)
		return
	}

	dto := BuyItemRequestDto{
		Item:     item,
		Price:    price,
		Status:   true,
		Time:     time.Now(),
		AllItems: a.Equipment.Items,
		History:  a.Equipment.History,
	}

	b, err := json.MarshalIndent(dto, "", "		")
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusInternalServerError)
		return
	}

	log.Println(dto)
	w.WriteHeader(http.StatusOK)
	w.Write(b)
}

func (a *App) HandlePauseMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	if a.Signals.IsPaused.Load() {
		log.Println(ErrAlreadyPaused)
		SendError(w, ErrAlreadyPaused, http.StatusConflict)
		return
	}

	a.sendSignal(w, a.Signals.Pause, "pause")
}

func (a *App) HandleStartMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	if !a.Signals.IsPaused.Load() {
		log.Println(ErrAlreadyStart)
		SendError(w, ErrAlreadyStart, http.StatusConflict)
		return
	}

	a.sendSignal(w, a.Signals.Start, "start")
}

func (a *App) HandleStopMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	if a.Signals.IsStopped.Load() {
		log.Println(ErrAlreadyStopped)
		SendError(w, ErrAlreadyStopped, http.StatusConflict)
		return
	}

	a.sendSignal(w, a.Signals.Stop, "stop")
}

func (a *App) HandleBuyEnergy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	value := r.URL.Query().Get("energy")
	if value == "" {
		log.Println(ErrZeroEnergy)
		SendError(w, ErrZeroEnergy, http.StatusBadRequest)
		return
	}

	energy, err := strconv.Atoi(value)
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusBadRequest)
		return
	}

	a.moreMtx.Lock()
	defer a.moreMtx.Unlock()

	if ok := a.Company.BuyEnergy(types.Energy(energy)); ok != nil {
		log.Println(ok)
		SendError(w, ok, http.StatusBadRequest)
		return
	}

	select {
	case a.Signals.EnergySignal <- struct{}{}:
		log.Println("energy signal sent")
		dto := BuyEnergyDto{
			Message: "energy succesfully purchased",
			Coin:    int64(a.Company.GetTotalCoin()),
			Energy:  int64(a.Company.GetTotalEnergy()),
			Time:    time.Now(),
		}

		b, err := json.MarshalIndent(dto, "", "		")
		if err != nil {
			log.Println(err)
			SendError(w, err, http.StatusInternalServerError)
		}
		log.Println(dto)
		w.WriteHeader(http.StatusOK)
		w.Write(b)

	default:
		log.Println(ErrChannelBlocked)
		SendError(w, ErrChannelBlocked, http.StatusServiceUnavailable)
	}
}

func (a *App) HandleProgrammStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	dto := AppRequestDto{
		Message:     "mining info:",
		Status:      a.active.Load(),
		TotalMiners: int64(len(a.Company.GetAllMiner())),
		TotalCoin:   int64(a.Company.GetTotalCoin()),
		TotalEnergy: int64(a.Company.GetTotalEnergy()),
		Start:       a.startTime,
		Now:         time.Since(a.startTime).String(),
	}

	b, err := json.MarshalIndent(dto, "", "		")
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusInternalServerError)
	}

	log.Println(dto)
	w.WriteHeader(http.StatusOK)
	w.Write(b)
}

func (a *App) HandleDeleteMiners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	minerTypePath := r.PathValue("type")
	count := r.URL.Query().Get("count")

	if count == "" {
		log.Println(ErrDeleteMinersByCount)
		SendError(w, ErrDeleteMinersByCount, http.StatusBadRequest)
		return
	}

	var minerType types.MinerType

	switch strings.ToLower(minerTypePath) {
	case "small", "small_miner", "smallminer":
		minerType = types.SmallMiner
	case "normal", "normal_miner", "normalminer":
		minerType = types.NormalMiner
	case "strong", "strong_miner", "strongminer":
		minerType = types.StrongMiner
	default:
		log.Println(ErrUndefinedMinerType)
		SendError(w, ErrUndefinedMinerType, http.StatusNotFound)
		return
	}

	if count == "all" {
		removed, err := a.Company.RemoveAllMinersBytype(minerType)
		if err != nil {
			log.Println(err)
			SendError(w, err, http.StatusNotFound)
			return
		}

		totalMiners := a.Company.GetMinersByType(minerType)
		dto := DeleteMinersDto{
			Message:      fmt.Sprintf("complete delete all %v", minerType),
			TotalMiners:  totalMiners,
			MinersDelete: int64(removed),
			Type:         minerType,
			TIme:         time.Now(),
		}

		b, err := json.MarshalIndent(dto, "", "		")
		if err != nil {
			log.Println(err)
			SendError(w, err, http.StatusInternalServerError)
			return
		}

		log.Println(dto)
		w.WriteHeader(http.StatusOK)
		w.Write(b)
		return
	}

	minerCount, err := strconv.Atoi(count)
	if err != nil {
		log.Println(ErrAnotherQuerriesType)
		SendError(w, ErrAnotherQuerriesType, http.StatusBadRequest)
		return
	}

	if minerCount <= 0 {
		log.Println(ErrZeroMiners)
		SendError(w, ErrZeroMiners, http.StatusBadRequest)
		return
	}

	removed, err := a.Company.RemoveMinerBYType(minerType, minerCount)
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusBadRequest)
		return
	}

	dto := DeleteMinersDto{
		Message:      fmt.Sprintf("complete delete %v, removed: %v miners", minerType, removed),
		TotalMiners:  a.Company.GetMinersByType(minerType),
		MinersDelete: int64(removed),
		Type:         minerType,
		TIme:         time.Now(),
	}

	b, err := json.MarshalIndent(dto, "", "		")
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusInternalServerError)
		return
	}

	log.Println(dto)
	w.WriteHeader(http.StatusOK)
	w.Write(b)
}

func (a *App) HandleGetRouter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	dto := a.GetAllRouters()
	b, err := json.MarshalIndent(dto, "", "	")
	if err != nil {
		log.Println(err)
		SendError(w, err, http.StatusInternalServerError)
		return
	}

	log.Println(dto)
	w.WriteHeader(http.StatusOK)
	w.Write(b)
}

func (a *App) HandlestartEnergy(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		log.Println(ErrFailedMethod)
		SendError(w, ErrFailedMethod, http.StatusMethodNotAllowed)
		return
	}

	a.StartEnergyMtx.Lock()
	defer a.StartEnergyMtx.Unlock()
	if a.StartEnergy.Load() {
		log.Println(ErrAlreadyMining)
		SendError(w, ErrAlreadyMining, http.StatusConflict)
		return
	}
	defer a.StartEnergy.Store(true)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Connection", "Keep-alive")
	w.Header().Set("Cache-Controll", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Access-Control-Allow-Origin", "http://localhost:1042")

	flusher, ok := w.(http.Flusher)
	if !ok {
		log.Println(ErrSSEnotSupported)
		SendError(w, ErrSSEnotSupported, http.StatusInternalServerError)
		return
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	start := time.Now()
	var addedEnergy int64

	for i := 1; i <= 10; i++ {
		pause, unpause, stop, _ := a.Signals.GetChannels()
		select {
		case <-r.Context().Done():
			log.Println("client disconnected")
			a.SendEvent(w, "disconnect", "client disconnected", flusher)
			return

		case <-a.ctx.Done():
			return

		case <-stop:
			log.Println("mining stopped")
			a.SendEvent(w, "stop", "passive mining stopped", flusher)
			return

		case <-pause:
			if !a.pauseAndWait(w, r, flusher, unpause, stop) {
				return
			}
		case <-ticker.C:
			addedEnergy += 300
			a.Company.AddEnergy(types.Energy(addedEnergy))

			dto := PassiveMiningRequest{
				Message:     fmt.Sprintf("passive miner added %d energy", addedEnergy),
				AddedEnergy: addedEnergy,
				TotalEnergy: int64(a.Company.GetTotalEnergy()),
				Iteration:   int64(i),
				Time:        time.Now(),
			}

			if i != 10 {
				a.SendPassiveMiningRequest(w, "process", dto, flusher)
			} else {
				dto.Message = "last iteration before miner delete...."
				dto.Worked = time.Since(start).String()
				a.SendPassiveMiningRequest(w, "finish", dto, flusher)
			}
		}
	}
}
