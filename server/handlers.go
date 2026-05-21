package server

import (
	"encoding/json"
	"fmt"
	"log"
	"modul/equipment"
	"modul/types"
	"net/http"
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

	a.startTime = time.Now()
	if len(a.Company.GetAllMiner()) == 0 {
		log.Println(ErrZeroMiners)
		SendError(w, ErrZeroMiners, http.StatusNotFound)
		return
	}

	miningResult, err := a.Miners.MinerPool(
		a.ctx,
		a.mControlla.pauseChan,
		a.mControlla.startChan,
		a.mControlla.stopChan,
		a.mControlla.SendEnergyChan)

	if err != nil {
		log.Println(w, err, http.StatusBadRequest)
		SendError(w, err, http.StatusBadRequest)
		return
	}

	go func() {
		for coin := range miningResult.CoinToBalance {
			a.Company.AddCoin(coin)
		}
	}()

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

	a.SendProgressEvent(w, "start",
		MiningUpdateDto{
			Message:     "Mining started!",
			TotalMiners: int64(len(a.Company.GetAllMiner())),
			TotalCoin:   int64(a.Company.GetTotalCoin()),
			TotalEnergy: int64(a.Company.GetTotalEnergy()),
			StartTime:   a.startTime,
		}, flusher)

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-a.mControlla.stopsse:
			a.SendEvent(w, "stop", "received stop signal", flusher)
			return

		case <-r.Context().Done():
			log.Println("client disconnected :/")
			return

		case <-a.mControlla.pausesse:
			a.SendEvent(w, "pause", "mining paused", flusher)
			select {
			case <-a.mControlla.startsse:
				a.SendEvent(w, "start", "mining unpaused", flusher)

			case <-a.mControlla.stopsse:
				a.SendEvent(w, "stop", "received stop signal", flusher)
				return

			case <-time.After(1 * time.Hour):
				log.Println("after 1 hour all miners sleep.....end work")
				a.SendEvent(w, "timeout", "after 1 hour all miners sleep.....end work", flusher)
				return
			}

		case <-ticker.C:
			if a.Miners.NeedEnergyFlag.Load() {
				a.SendEvent(w, "pause", "wait energy", flusher)

				for {
					if !a.Miners.NeedEnergyFlag.Load() {
						a.SendEvent(w, "start", "energy received", flusher)
						break
					}

					select {
					case <-a.ctx.Done():
						return

					case <-time.After(200 * time.Millisecond):
						if a.Equipment.GetStatuses() {
							dto := MiningUpdateDto{
								Message:     "game completed",
								TotalMiners: int64(len(a.Company.GetAllMiner())),
								TotalEnergy: int64(a.Company.GetTotalEnergy()),
								TotalCoin:   int64(a.Company.GetTotalCoin()),
								StartTime:   a.startTime,
								TimeNow:     time.Now().String(),
							}
							a.SendProgressEvent(w, "complete", dto, flusher)
							return
						}

					case <-a.mControlla.stopsse:
						a.SendEvent(w, "stop", "mining stopped", flusher)
						return

					case <-a.mControlla.pausesse:
						a.SendEvent(w, "pause", "mining paused", flusher)
						select {
						case <-a.mControlla.startsse:
							a.SendEvent(w, "start", "mining unpaused", flusher)
							break

						case <-a.mControlla.stopsse:
							a.SendEvent(w, "stop", "mining stopped", flusher)
							return

						case <-a.ctx.Done():
							return

						case <-time.After(1 * time.Hour):
							a.SendEvent(w, "timeout", "after 1 hour miners is paused, end work", flusher)
							log.Println("after 1 hour miners is paused, end work")
							return
						}
					}
				}
			}
			/////////////

			dto := MiningUpdateDto{
				Message:     "miners worked",
				TotalMiners: int64(len(a.Company.GetAllMiner())),
				TotalEnergy: int64(a.Company.GetTotalEnergy()),
				TotalCoin:   int64(a.Company.GetTotalCoin()),
				StartTime:   a.startTime,
				TimeNow:     time.Now().String(),
			}

			log.Println(dto)
			a.SendProgressEvent(w, "process", dto, flusher)
			if a.Equipment.GetStatuses() {
				dto := MiningUpdateDto{
					Message:     "game completed",
					TotalMiners: int64(len(a.Company.GetAllMiner())),
					TotalEnergy: int64(a.Company.GetTotalEnergy()),
					TotalCoin:   int64(a.Company.GetTotalCoin()),
					StartTime:   a.startTime,
					TimeNow:     time.Now().String(),
				}
				a.SendProgressEvent(w, "complete", dto, flusher)
				return
			}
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

	if a.Company.GetTotalCoin() < types.Coin(price) {
		log.Println(equipment.ErrNeedMoney)
		SendError(w, equipment.ErrNeedMoney, http.StatusBadRequest)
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

	if a.Miners.MinerCondition.IsPaused {
		log.Println(ErrAlreadyPaused)
		SendError(w, ErrAlreadyPaused, http.StatusConflict)
		return
	}

	select {
	case a.mControlla.pauseChan <- struct{}{}:
		dto := controllerDto{
			Message: "received pause signal",
			start:   a.startTime,
			now:     time.Since(a.startTime),
		}

		b, err := json.MarshalIndent(dto, "", "		")
		if err != nil {
			log.Println(err)
			SendError(w, err, http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusOK)
		w.Write(b)

	default:
		log.Println(ErrChannelBlocked)
		SendError(w, ErrChannelBlocked, http.StatusInternalServerError)
		return
	}

	select {
	case a.mControlla.pausesse <- struct{}{}:

	default:
		log.Println(ErrChannelBlocked)
		SendError(w, ErrChannelBlocked, http.StatusInternalServerError)
		return
	}
}

func (a *App) HandleStartMiners(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandleStopMiners(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandleProgrammStatus(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandleBuyEnergy(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandleDeleteMiners(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandleGetRouter(w http.ResponseWriter, r *http.Request) {}

func (a *App) HandlestartEnergy(w http.ResponseWriter, r *http.Request) {}
