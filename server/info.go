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

	//
	minerWork      *miner.MinerWork
	company        *company.CompanyInfo
	EnergyReceived atomic.Bool
}

func NewMiningController() *MiningController {
	return &MiningController{
		mtx:            sync.RWMutex{},
		pauseChan:      make(chan struct{}),
		startChan:      make(chan struct{}),
		stopChan:       make(chan struct{}),
		SendEnergyChan: make(chan struct{}),
		EnergyReceived: atomic.Bool{},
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
	ctx, cancelCtx := context.WithCancel(context.Background())
	app := &App{
		ctx:            ctx,
		cancelCtx:      cancelCtx,
		mtx:            sync.RWMutex{},
		mineMtx:        sync.RWMutex{},
		moreMtx:        sync.RWMutex{},
		EndMtx:         sync.RWMutex{},
		startTime:      time.Now(),
		endTime:        nil,
		active:         atomic.Bool{},
		wg:             sync.WaitGroup{},
		wg2:            sync.WaitGroup{},
		wg3:            sync.WaitGroup{},
		StartEnergy:    atomic.Bool{},
		StartEnergyMtx: sync.RWMutex{},
		once:           sync.Once{},
	}

	if app.Company = comp; app.Company == nil {
		return nil, ErrCreateCompany
	}
	if app.Equipment = store; app.Equipment == nil {
		return nil, ErrCreateStore
	}
	app.Company.SetStore(app.Equipment)

	app.mControlla = NewMiningController()
	app.Miners.MinerCondition.PauseHandler = app.mControlla.pauseChan
	app.Miners.MinerCondition.StartHandler = app.mControlla.startChan
	app.Miners.MinerCondition.StopHandler = app.mControlla.stopChan
	app.Miners.MinerCondition.WaitWEHand = app.mControlla.SendEnergyChan

	go app.Miners.SignalDispatcher(app.writeCtx)
	return app, nil
}
