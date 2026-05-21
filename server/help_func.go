package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"modul/miner"
	"modul/types"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/k0kubun/pp"
)

func (e ErrDto) ToString() string {
	b, err := json.MarshalIndent(e, "", "	")
	if err != nil {
		return fmt.Sprintf("failed to convert error message: %v", err.Error())
	}

	return string(b)
}

func SendError(w http.ResponseWriter, err error, defaultStatus int) {
	dto := ErrDto{
		message: err.Error(),
		at:      time.Now(),
	}

	status := GetHTTPStatus(err, defaultStatus)

	http.Error(w, dto.ToString(), status)
}

func (a *App) SendEvent(w http.ResponseWriter, event string, message string, flusher http.Flusher) {
	data := MiningUpdateDto{
		Message:     message,
		TotalMiners: int64(len(a.Company.GetAllMiner())),
		TotalCoin:   int64(a.Company.GetTotalCoin()),
		TotalEnergy: int64(a.Company.GetTotalEnergy()),
		StartTime:   a.startTime,
		TimeNow:     time.Since(a.startTime).String(),
	}

	dataDto, err := json.Marshal(data)
	if err != nil {
		log.Println("failed marshal sse responce")
		fmt.Fprintf(w, "event: error\n")
		fmt.Fprintf(w, "data: internalServerError: %s\n\n", err.Error())
		flusher.Flush()
		return
	}

	dataStr := string(dataDto)
	pp.Printf("event: %s \n data: %v\n", event, data)
	fmt.Fprintf(w, "event: %s\n", event)
	fmt.Fprintf(w, "data: %s\n\n", dataStr)
	flusher.Flush()
}

func (a *App) SendProgressEvent(w http.ResponseWriter, event string, message MiningUpdateDto, flusher http.Flusher) {
	dataDto, err := json.Marshal(message)
	if err != nil {
		log.Println("failed marshal sse responce")
		fmt.Fprintf(w, "event: error\n")
		fmt.Fprintf(w, "data: internalServerError: %s\n\n", err.Error())
		flusher.Flush()
		return
	}

	datastr := string(dataDto)
	fmt.Fprintf(w, "event: %s\n", event)
	fmt.Fprintf(w, "data: %s\n\n", datastr)
	flusher.Flush()
}

func (a *App) GetAllRouters() []RouterDto {
	return []RouterDto{
		{"POST", "/mine/create", "_", "create miners"},
		{"PATCH", "/mine/create", "_", "run mining"},
		{"POST", "/mine/buy", "energy", "buy energy"},
		{"PATCH", "/mine/buy", "item", "buy item"},
		{"POST", "/mine/pause", "_", "pause mining"},
		{"POST", "/mine/start", "_", "unpause mining"},
		{"POST", "/mine/stop", "_", "stop mining"},
		{"GET", "/mine/info", "_", "get company info"},
		{"DELETE", "/mine/{type}", "count", "delete miners"},
		{"POST", "/mine/bust", "_", "start passive mining"},
	}
}

func (a *App) SendPassiveMiningRequest(w http.ResponseWriter, event string, message PassiveMiningRequest, flusher http.Flusher) {
	b, err := json.Marshal(message)
	if err != nil {
		log.Println("event: error, data: failed convert sse responce")
		fmt.Fprintf(w, "event: error\n")
		fmt.Fprintf(w, "data: failed convert sse responce\n\n")
		flusher.Flush()
	}

	data := string(b)
	pp.Printf("event: %s, data: %s", event, data)
	fmt.Fprintf(w, "event: %s\n", event)
	fmt.Fprintf(w, "data: %s\n\n", data)
	flusher.Flush()
}

func (a *App) AddMiners(minerType types.MinerType, miners int, wg *sync.WaitGroup) error {
	defer wg.Done()

	if _, ok := types.ValidMinerTypes[minerType]; !ok {
		return ErrNilObject
	}

	for range miners {
		miner := miner.NewMiner(minerType)
		a.Company.AddMiner(miner)
	}
	return nil
}

func (a *App) MonitorEnergy(ctx context.Context) bool {
	if types.Coin(a.Company.GetTotalEnergy()) < types.Coin(a.Company.GetMinEnergy()) {
		select {
		case <-ctx.Done():
			return false
		case <-a.mControlla.SendEnergyChan:
			return true
		case <-time.After(20 * time.Minute):
			return false
		}
	}
	return true
}

func (m *AddMinersDtoRequest) decodeJsonBodyByType(body io.Reader) error {
	var dto map[string]interface{}
	if err := json.NewDecoder(body).Decode(&dto); err != nil {
		return err
	}

	for k, value := range dto {
		switch strings.ToLower(k) {
		case "small_miner", "smallminer", "small":
			if v, ok := value.(float64); ok {
				m.SmallMiner = int(v)
			}

		case "normal_miner", "normalminer", "normal":
			if v, ok := value.(float64); ok {
				m.NormalMiner = int(v)
			}

		case "strong_miner", "strongminer", "strong":
			if v, ok := value.(float64); ok {
				m.StrongMiner = int(v)
			}
		}
	}
	return nil
}
