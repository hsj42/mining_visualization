package miner

import (
	"modul/dispatcher"
	"modul/types"
	"sync"
	"sync/atomic"
	"time"
)

type MinerInfo struct {
	Class       types.MinerType
	ID          atomic.Int64
	Energy      types.Energy
	Coin        types.Coin
	CreditPrice types.Coin
	PaidAmount  types.Coin
	isPaid      bool
	WorkDelay   int64
	TotalMined  atomic.Int64
	CreateTime  time.Time
	isRunning   atomic.Bool
}

func NewMiner(m types.MinerType) *MinerInfo {
	miner := MinerInfo{
		Class:       m,
		Energy:      m.GetEnergy(),
		Coin:        m.GetCoin(),
		CreditPrice: m.GetCreditPrice(),
		isPaid:      false,
		WorkDelay:   m.GetWorkDelay(),
		CreateTime:  time.Now(),
	}

	miner.ID.Store(m.GetNextId())
	return &miner
}

type MinerCondition struct {
	EnergyCheckInterval time.Duration
	mtx                 sync.RWMutex
	startOnce           sync.Once
	Wg                  sync.WaitGroup
	mu                  sync.Mutex
}

func NewMinerCondition() *MinerCondition {
	return &MinerCondition{
		mtx:       sync.RWMutex{},
		startOnce: sync.Once{},
		mu:        sync.Mutex{},
		Wg:        sync.WaitGroup{},
	}
}

type Company interface {
	GetAllMiner() map[int64]*MinerInfo
	GetTotalEnergy() types.Energy
	AddCoinToMinerStore(types.Coin)
	SpendEnergy(types.Energy)
	TrySpendEnergy(energy types.Energy) bool
	AddEnergy(energy types.Energy)
}

type MinerWork struct {
	signal         *dispatcher.Signals
	company        Company
	MinerCondition *MinerCondition
	mtx            sync.RWMutex
}

func NewMinerWork(company Company, signal *dispatcher.Signals) *MinerWork {
	return &MinerWork{
		company:        company,
		signal:         signal,
		MinerCondition: NewMinerCondition(),
		mtx:            sync.RWMutex{},
	}
}
