package server

import (
	"modul/equipment"
	"modul/types"
	"time"
)

type AddMinersDtoRequest struct {
	SmallMiner  int
	NormalMiner int
	StrongMiner int
}

type ErrDto struct {
	message string
	at      time.Time
}

type AddToSend struct {
	Message   string              `json:"message"`
	AllMiners int64               `json:"all_miners_in_programm"`
	Miners    AddMinersDtoRequest `json:"miners_added"`
	At        string              `json:"add_time"`
}

type MiningUpdateDto struct {
	Message     interface{} `json:"message"`
	TotalMiners int64       `json:"total_miners"`
	TotalCoin   int64       `json:"coin_mined"`
	TotalEnergy int64       `json:"total_energy"`
	StartTime   time.Time   `json:"start"`
	TimeNow     string      `json:"time_now"`
}

type BuyItemRequestDto struct {
	Item     string                                 `json:"item"`
	Price    int64                                  `json:"price"`
	Status   bool                                   `json:"status"`
	Time     time.Time                              `json:"time"`
	AllItems map[equipment.ItemType]*equipment.Item `json:"all_items_in_store"`
	History  map[equipment.ItemType]equipment.Item  `json:"purchase_history"`
}

type ControllerRequestDto struct {
	Message   string        `json:"message"`
	Start     time.Time     `json:"start_mining"`
	Purchased time.Duration `json:"purchase_time"`
}

type AppRequestDto struct {
	Message     string        `json:"message"`
	Status      bool          `json:"active"`
	TotalMiners int64         `json:"total_miners"`
	TotalCoin   int64         `json:"total_coin"`
	TotalEnergy int64         `json:"total_energy"`
	Start       time.Time     `json:"start_time"`
	Now         time.Duration `json:"passed_time"`
}

type BuyEnergyDto struct {
	Message string    `json:"message"`
	Coin    int64     `json:"coin_now"`
	Energy  int64     `json:"energy_now"`
	Time    time.Time `json:"time_operation"`
}

type DeleteMinersDto struct {
	Message      string          `json:"message"`
	TotalMiners  int64           `json:"total_miners_of_this_type"`
	MinersDelete int64           `json:"miners_deleted"`
	Type         types.MinerType `json:"miner_type"`
	TIme         time.Time       `json:"delete_time"`
}

type RouterDto struct {
	Method      string `json:"method"`
	Path        string `json:"path"`
	Query       string `json:"query"`
	Description string `json:"description"`
}

type PassiveMiningRequest struct {
	Message     string    `json:"message"`
	AddedEnergy int64     `json:"added_energy"`
	TotalEnergy int64     `json:"total_energy"`
	Iteration   int64     `json:"iteration"`
	Time        time.Time `json:"added_time"`
	Worked      string    `json:"miner_worked"`
}

type controllerDto struct {
	Message string
	start   time.Time
	now     time.Duration
}
