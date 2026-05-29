package miner

import (
	"context"
	"log"
	"modul/types"
	"sync"
	"sync/atomic"
	"time"
)

func (m *MinerWork) MonitorEnergy(ctx context.Context, miner *MinerInfo) error {
	if m.signal.IsStopped.Load() {
		return ErrMiningStopped
	}

	if m.company.GetTotalEnergy() >= miner.Class.GetEnergy() {
		return nil
	}

	m.signal.NeedEnergy.Store(true)

	var reason atomic.Int64

	go func() {
		var r int64
		select {
		case <-ctx.Done():
			r = 1
		case <-time.After(30 * time.Minute):
			r = 2
		case <-m.signal.StopSse:
			r = 3
		}
		reason.Store(r)
		m.signal.IsStopped.Store(true)
		m.signal.CondEnergy.Broadcast()
	}()

	log.Printf("miner: %s N: %v wait energy", miner.Class, miner.ID.Load())

	m.signal.CondEnergy.L.Lock()
	for m.signal.NeedEnergy.Load() && !m.signal.IsStopped.Load() {
		m.signal.CondEnergy.Wait()
	}
	m.signal.CondEnergy.L.Unlock()

	switch reason.Load() {
	case 0:
		if m.signal.IsStopped.Load() {
			return ErrMiningStopped
		}
		log.Printf("miner: %s N: %v got energy", miner.Class, miner.ID.Load())
		m.signal.NeedEnergy.Store(false)
	case 1:
		return ctx.Err()
	case 2:
		return ErrEnergyTimeout
	case 3:
		return ErrMiningStopped
	}
	return nil
}

type MinerResponce struct {
	CoinToBalance <-chan types.Coin
}

func (m *MinerWork) run(
	ctx context.Context,
	miner *MinerInfo,
	transferPoint chan<- types.Coin,
	wg *sync.WaitGroup,
) {
	defer func() {
		miner.isRunning.Store(false)
		wg.Done()
	}()

	if miner == nil {
		return
	}

	ticker := time.NewTicker(time.Duration(miner.WorkDelay))
	defer ticker.Stop()

	var coinToBuyStation = miner.Coin / 3
	var coinToTotalBank = miner.Coin - coinToBuyStation
	var fullCoinToBank = miner.Coin

	for {
		select {
		case <-ctx.Done():
			log.Printf("%v N: %v stop work \n", miner.Class, miner.ID.Load())
			return
		case <-ticker.C:
			log.Printf("miner: %s N: %v mined....\n", miner.Class, miner.ID.Load())

			if err := m.waitForEnergy(ctx, miner); err != nil {
				log.Printf("%v N: %v error: %v", miner.Class, miner.ID.Load(), err)
				return
			}

			if m.signal.IsPaused.Load() {
				if !m.handlePause(ctx, miner) {
					return
				}
			}

			if m.signal.IsStopped.Load() {
				log.Printf("%v N: %v is stopped\n", miner.Class, miner.ID.Load())
				return
			}

			if !m.company.TrySpendEnergy(miner.Energy) {
				log.Printf("%s N: %v not enough energy, waiting next cycle",
					miner.Class, miner.ID.Load())
				continue
			}

			sendToBank := coinToTotalBank
			if miner.isPaid {
				sendToBank = fullCoinToBank
			}

			select {
			case <-ctx.Done():
				m.company.AddEnergy(miner.Energy)
				return
			case transferPoint <- sendToBank:
				log.Printf("%s N: %v complete mined %v coin, energy spent",
					miner.Class, miner.ID.Load(), miner.Coin)

				if m.signal.IsComplete.Load() {
					return
				}

				if !miner.isPaid {
					m.company.AddCoinToMinerStore(coinToBuyStation)
					m.mtx.Lock()
					miner.PaidAmount += coinToBuyStation
					if miner.CreditPrice <= miner.PaidAmount {
						miner.isPaid = true
						log.Printf("%v N: %v successfully purchased",
							miner.Class, miner.ID.Load())
					}
					m.mtx.Unlock()
				}
			}
		}
	}
}

func (m *MinerWork) waitForEnergy(ctx context.Context, miner *MinerInfo) error {
	for {
		if m.company.GetTotalEnergy() >= miner.Class.GetEnergy() {
			return nil
		}

		if m.signal.IsStopped.Load() {
			return ErrMiningStopped
		}

		if err := m.MonitorEnergy(ctx, miner); err != nil {
			return err
		}
	}
}

func (m *MinerWork) handlePause(ctx context.Context, miner *MinerInfo) bool {
	var reason atomic.Int64

	go func() {
		var r int64
		select {
		case <-ctx.Done():
			r = 1
		case <-time.After(30 * time.Minute):
			r = 2
		}
		reason.Store(r)
		m.signal.IsStopped.Store(true)
		m.signal.CondPause.Broadcast()
	}()

	log.Printf("%v N: %v is paused\n", miner.Class, miner.ID.Load())

	m.signal.CondPause.L.Lock()
	for m.signal.IsPaused.Load() && !m.signal.IsStopped.Load() {
		m.signal.CondPause.Wait()
	}
	m.signal.CondPause.L.Unlock()

	switch reason.Load() {
	case 1:
		log.Printf("%v N: %v stop work \n", miner.Class, miner.ID.Load())
		return false
	case 2:
		log.Println(ErrEnergyTimeout)
		return false
	case 0:
		if m.signal.IsStopped.Load() {
			log.Printf("%v N: %v is stopped\n", miner.Class, miner.ID.Load())
			return false
		}
		log.Printf("%v N: %v unpaused\n", miner.Class, miner.ID.Load())
		return true
	}
	return true
}

func (a *MinerWork) MinerPool(ctx context.Context) (*MinerResponce, error) {
	miners := a.company.GetAllMiner()
	if len(miners) == 0 {
		return nil, ErrNotEnoughMiners
	}

	coinTransferPoint := make(chan types.Coin, len(miners))

	var startedCount int
	for _, miner := range miners {
		if miner.isRunning.Load() {
			log.Printf("%v N: %v already running,skipped", miner.Class, miner.ID.Load())
			continue
		}
		miner.isRunning.Store(true)

		select {
		case <-ctx.Done():
			log.Printf("%v N: %v stop work \n", miner.Class, miner.ID.Load())
			return nil, nil
		default:
			a.signal.CondPause.L.Lock()
			for a.signal.IsPaused.Load() {
				if a.signal.IsStopped.Load() {
					log.Println("miner pool stopped")
					return nil, nil
				}
				a.signal.CondPause.Wait()
			}
			a.signal.CondPause.L.Unlock()

			if a.signal.IsStopped.Load() {
				log.Println("miner pool stopped")
				return nil, nil
			}

			if err := a.MonitorEnergy(ctx, miner); err != nil {
				return nil, err
			}

			startedCount++
			a.MinerCondition.Wg.Add(1)
			go a.run(ctx, miner, coinTransferPoint, &a.MinerCondition.Wg)
		}
	}

	if startedCount == 0 {
		close(coinTransferPoint)
		return nil, ErrNotEnoughMiners
	}

	go func() {
		a.MinerCondition.Wg.Wait()
		close(coinTransferPoint)
	}()

	return &MinerResponce{
		CoinToBalance: coinTransferPoint,
	}, nil
}
