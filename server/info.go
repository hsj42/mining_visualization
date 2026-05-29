package server

import (
	"context"
	"modul/company"
	"modul/dispatcher"
	"modul/equipment"
	"modul/miner"
	"sync"
	"sync/atomic"
	"time"
)

type App struct {
	Company        *company.CompanyInfo
	Miners         *miner.MinerWork
	Equipment      *equipment.Store
	Signals        *dispatcher.Signals
	ctx            context.Context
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

func NewApp(comp *company.CompanyInfo, mine *miner.MinerWork, store *equipment.Store, signal *dispatcher.Signals, mainCtx context.Context) (*App, error) {
	app := &App{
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
		ctx:            mainCtx,
	}

	if app.Company = comp; app.Company == nil {
		return nil, ErrCreateCompany
	}
	if app.Equipment = store; app.Equipment == nil {
		return nil, ErrCreateStore
	}

	if app.Signals = signal; app.Signals == nil {
		return nil, ErrCreateDispatcher
	}

	app.Company.SetStore(app.Equipment)

	app.Miners = miner.NewMinerWork(app.Company, app.Signals)

	return app, nil
}
