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
	pausesse  chan struct{}
	startsse  chan struct{}
	stopsse   chan struct{}
	energysse chan struct{}
	//
	IsPaused  atomic.Bool
	minerWork *miner.MinerWork
	company   *company.CompanyInfo
}

func NewMiningController() *MiningController {
	return &MiningController{
		mtx:            sync.RWMutex{},
		pauseChan:      make(chan struct{}),
		startChan:      make(chan struct{}),
		stopChan:       make(chan struct{}),
		SendEnergyChan: make(chan struct{}),
		pausesse:       make(chan struct{}, 1),
		startsse:       make(chan struct{}, 1),
		stopsse:        make(chan struct{}, 1),
		energysse:      make(chan struct{}, 1),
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
	ctx, cancelCtx := context.WithCancel(context.Background())
	writeCtx, writeCancel := context.WithCancel(ctx)

	app := &App{
		ctx:            ctx,
		cancelCtx:      cancelCtx,
		writeCtx:       writeCtx,
		writeCtxCancel: writeCancel,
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

	app.Miners = miner.NewMinerWork(app.Company)
	app.mControlla = NewMiningController()

	return app, nil
}
