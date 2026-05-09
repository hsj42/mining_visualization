package server

import (
	"context"
	"modul/company"
	"modul/equipment"
	"modul/miner"
	"sync"
	"sync/atomic"
	"time"
)

type MiningController struct {
	mtx            sync.RWMutex
	pauseChan      chan struct{}
	startChan      chan struct{}
	stopChan       chan struct{}
	SendEnergyChan chan struct{}
	IsPaused       atomic.Bool
	minerWork      *miner.MinerWork
	company        *company.CompanyInfo
}

func NewMiningController() *MiningController {
	return &MiningController{
		mtx:            sync.RWMutex{},
		pauseChan:      make(chan struct{}),
		startChan:      make(chan struct{}),
		stopChan:       make(chan struct{}),
		SendEnergyChan: make(chan struct{}),
		IsPaused:       atomic.Bool{},
	}
}

type App struct {
	Company        *company.CompanyInfo
	Miners         *miner.MinerWork
	Equipment      *equipment.Store
	mControlla     *MiningController
	ctx            context.Context
	cancelCtx      context.CancelFunc
	writeCtx       context.Context
	writeCtxCancel context.CancelFunc
	mtx            sync.RWMutex
	mineMtx        sync.RWMutex
	moreMtx        sync.RWMutex
	EndMtx         sync.RWMutex
	startTime      time.Time
	endTime        *time.Duration
	active         atomic.Bool
	wg             sync.WaitGroup
	wg2            sync.WaitGroup
	wg3            sync.WaitGroup
	StartEnergy    atomic.Bool
	StartEnergyMtx sync.RWMutex
	miningResult   *miner.MinerResponce
	once           sync.Once
	miningCancel   context.CancelFunc
}

func NewApp(comp *company.CompanyInfo, mine *miner.MinerWork, store *equipment.Store) (*App, error) {
	
}
