package miner

import (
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
	PauseHandler <-chan struct{}
	StartHandler <-chan struct{}
	StopHandler  <-chan struct{}
	WaitWEHand   <-chan struct{} //эти каналы я принимаю из сигнала хендлеров и записываю в эти каналы

	PauseMine      chan struct{}
	StartMine      chan struct{}
	StopMine       chan struct{}
	WaitEnergyMine chan struct{}

	IsPaused            atomic.Bool
	IsStopped           atomic.Bool
	IsDone              atomic.Bool
	EnergyCheckInterval time.Duration
	mtx                 sync.RWMutex
	startOnce           sync.Once
	checkMtx            sync.RWMutex

	mu   sync.Mutex
	cond *sync.Cond
}

func NewMinerCondition() *MinerCondition {
	mu := sync.Mutex{}
	cond := sync.NewCond(&mu)

	return &MinerCondition{
		PauseMine:      make(chan struct{}),
		StartMine:      make(chan struct{}),
		StopMine:       make(chan struct{}),
		WaitEnergyMine: make(chan struct{}, 100),
		checkMtx:       sync.RWMutex{},
		mtx:            sync.RWMutex{},
		startOnce:      sync.Once{},
		cond:           cond,
		IsPaused:       atomic.Bool{},
		IsStopped:      atomic.Bool{},
		IsDone:         atomic.Bool{},
	}
}

type Company interface {
	GetAllMiner() map[int64]*MinerInfo
	GetTotalEnergy() types.Energy
	AddCoinToMinerStore(types.Coin)
	SpendEnergy(types.Energy)
}

type MinerWork struct {
	company           Company
	MinerCondition    *MinerCondition
	mtx               sync.RWMutex
	NeedEnergyFlag    atomic.Bool
	coinTransferPoint chan types.Coin
}

func NewMinerWork(company Company) *MinerWork {
	mw := &MinerWork{
		company:           company,
		MinerCondition:    NewMinerCondition(),
		mtx:               sync.RWMutex{},
		NeedEnergyFlag:    atomic.Bool{},
		coinTransferPoint: make(chan types.Coin),
	}
	return mw
}
