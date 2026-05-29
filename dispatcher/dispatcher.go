package dispatcher

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
)

type Signals struct {
	Pause        chan struct{}
	Start        chan struct{}
	Stop         chan struct{}
	EnergySignal chan struct{}

	PauseSse        chan struct{}
	StartSse        chan struct{}
	StopSse         chan struct{}
	EnergySignalSse chan struct{}

	Ctx       context.Context
	CancelCtx context.CancelFunc

	IsPaused   atomic.Bool
	NeedEnergy atomic.Bool
	IsStopped  atomic.Bool
	IsComplete atomic.Bool
	Mu         sync.Mutex

	CondPause  *sync.Cond
	CondEnergy *sync.Cond
}

func NewSignals() *Signals {
	muP := sync.Mutex{}
	muE := sync.Mutex{}

	condP := *sync.NewCond(&muP)
	condE := *sync.NewCond(&muE)

	signal := &Signals{
		Pause:           make(chan struct{}),
		Start:           make(chan struct{}),
		Stop:            make(chan struct{}),
		EnergySignal:    make(chan struct{}),
		PauseSse:        make(chan struct{}),
		StartSse:        make(chan struct{}),
		StopSse:         make(chan struct{}),
		EnergySignalSse: make(chan struct{}),
		IsPaused:        atomic.Bool{},
		IsStopped:       atomic.Bool{},
		IsComplete:      atomic.Bool{},
		NeedEnergy:      atomic.Bool{},
		Mu:              sync.Mutex{},
		CondPause:       &condP,
		CondEnergy:      &condE,
	}

	signal.Ctx, signal.CancelCtx = context.WithCancel(context.Background())
	return signal
}

func (s *Signals) SignalDispatcher() {
	for {
		select {
		case <-s.Ctx.Done():
			log.Println("dispatcher context cancelled, stopping")
			return
		case <-s.Pause:
			s.Mu.Lock()
			log.Println("received pause signal")
			s.IsPaused.Store(true)
			close(s.PauseSse)
			s.PauseSse = make(chan struct{})
			s.CondPause.Broadcast()
			s.Mu.Unlock()

		case <-s.Start:
			s.Mu.Lock()
			log.Println("received start signal")
			s.IsPaused.Store(false)
			close(s.StartSse)
			s.StartSse = make(chan struct{})
			s.CondPause.Broadcast()
			s.Mu.Unlock()

		case <-s.Stop:
			s.Mu.Lock()
			log.Println("received stop signal")
			s.IsStopped.Store(true)
			close(s.StopSse)
			s.StopSse = make(chan struct{})
			s.CondEnergy.Broadcast()
			s.CondPause.Broadcast()
			s.Mu.Unlock()

		case <-s.EnergySignal:
			s.Mu.Lock()
			log.Println("received energy purchase signal")
			s.NeedEnergy.Store(false)
			close(s.EnergySignalSse)
			s.EnergySignalSse = make(chan struct{})
			s.CondEnergy.Broadcast()
			s.Mu.Unlock()
		}
	}
}

func (s *Signals) GetChannels() (pause, start, stop, energy chan struct{}) {
	return s.PauseSse, s.StartSse, s.StopSse, s.EnergySignalSse
}
