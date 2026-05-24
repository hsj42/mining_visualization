package miner

import (
	"context"
	"log"
	"modul/types"
	"time"
)

func (m *MinerWork) MonitorEnergy(ctx context.Context, miner *MinerInfo, weEnergy <-chan struct{}) error {
	var firstCheck bool

	m.MinerCondition.startOnce.Do(func() {
		firstCheck = m.company.GetTotalEnergy() < miner.Class.GetEnergy()
	})

	if firstCheck {
		return ErrNeedEnergy
	}

	if m.company.GetTotalEnergy() >= miner.Class.GetEnergy() {
		return nil
	}

	m.NeedEnergyFlag.Store(true)

	log.Printf("miner: %s N: %v wait energy", miner.Class, miner.ID.Load())

	select {
	case <-weEnergy:
		log.Printf("miner: %s N: %v got energy", miner.Class, miner.ID.Load())
		m.NeedEnergyFlag.Store(false)
		return nil

	case <-time.After(30 * time.Minute):
		log.Println("energy wait timeout")
		return ErrEnergyTimeout
	case <-ctx.Done():
		return ctx.Err()
	}
}

type MinerResponce struct {
	CoinToBalance <-chan types.Coin
}

func (m *MinerCondition) GetCHannels() (pause, start, stop, WEHand <-chan struct{}) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.PauseMine, m.StartMine, m.StopMine, m.WaitEnergyMine
}

func (m *MinerWork) run(
	ctx context.Context,
	miner *MinerInfo,
	transferPoint chan<- types.Coin,
) {
	if miner == nil {
		return
	}

	ticker := time.NewTicker(time.Duration(miner.WorkDelay))
	defer ticker.Stop()

	var coinToBuyStation = miner.Coin / 3
	var coinToTotalBank = miner.Coin - coinToBuyStation
	var fullCoinToBank = miner.Coin

	for {
		pause, start, stop, WEmine := m.MinerCondition.GetCHannels()

		select {
		case <-ctx.Done():
			return

		case <-pause:
			log.Printf("miner: %s N: %v is paused\n", miner.Class, miner.ID.Load())
			select {
			case <-start:
				log.Printf("miner: %s N: %v unpaused\n", miner.Class, miner.ID.Load())

			case <-stop:
				log.Printf("miner: %s N: %v stop working\n", miner.Class, miner.ID.Load())
				return

			case <-ctx.Done():
				return

			case <-time.After(30 * time.Minute):
				log.Printf("miner N: %v time out\n", miner.ID.Load())
				return
			}
		case <-stop:
			log.Printf("miner: %s N: %v stop working\n", miner.Class, miner.ID.Load())
			return

		default:
			if err := m.MonitorEnergy(ctx, miner, WEmine); err != nil {
				return
			}
		}

		select {
		case <-stop:
			log.Printf("miner: %s N: %v stop working\n", miner.Class, miner.ID.Load())
			return

		case <-ctx.Done():
			log.Printf("miner: %s N: %v stop work \n", miner.Class, miner.ID.Load())
			return

		case <-ticker.C:
			log.Printf("miner: %s N: %v mined....\n", miner.Class, miner.ID.Load())
			sendToBank := coinToTotalBank
			if miner.isPaid {
				sendToBank = fullCoinToBank
			}

			select {
			case <-ctx.Done():
				log.Printf("miner: %s N: %v stop work \n", miner.Class, miner.ID.Load())
				return

			case transferPoint <- sendToBank:

				log.Printf("miner: %s N: %v complete mined %v coin \n", miner.Class, miner.ID.Load(), miner.Coin)

				if err := m.MonitorEnergy(ctx, miner, WEmine); err != nil {
					return
				} else {
					m.company.SpendEnergy(miner.Class.GetEnergy())
				}

				if !miner.isPaid {
					m.company.AddCoinToMinerStore(coinToBuyStation)

					m.mtx.Lock()
					miner.PaidAmount += coinToBuyStation

					if miner.CreditPrice <= miner.PaidAmount {
						miner.isPaid = true
						log.Printf("miner: %s N: %v succesfully purchased, miner price: %v", miner.Class, miner.ID.Load(), miner.CreditPrice)
					}
					m.mtx.Unlock()
				}
			}
		}
	}
}

func (a *MinerWork) MinerPool(ctx context.Context, pause, start, stop, WEenergy chan struct{}) (*MinerResponce, error) {
	a.MinerCondition.PauseHandler = pause
	a.MinerCondition.StartHandler = start
	a.MinerCondition.StopHandler = stop
	a.MinerCondition.WaitWEHand = WEenergy

	miners := a.company.GetAllMiner()
	if len(miners) == 0 {
		return nil, ErrNotEnoughMiners
	}

	coinTransferPoint := make(chan types.Coin, len(miners))

	go a.SignalDispatcher(ctx, coinTransferPoint)

	for _, miner := range miners {
		a.MinerCondition.cond.L.Lock()
		for a.MinerCondition.IsPaused.Load() {
			if a.MinerCondition.IsStopped.Load() {
				log.Println("miner pool stopped")
				return nil, nil
			}
			a.MinerCondition.cond.Wait()
		}
		a.MinerCondition.cond.L.Unlock()

		if a.MinerCondition.IsStopped.Load() {
			log.Println("miner pool stopped")
			return nil, nil
		}
		if a.MinerCondition.IsDone.Load() {
			return nil, nil
		}

		if err := a.MonitorEnergy(ctx, miner, WEenergy); err != nil {
			return nil, err
		}

		go a.run(ctx, miner, coinTransferPoint)
	}

	return &MinerResponce{
		CoinToBalance: coinTransferPoint,
	}, nil
}

func (a *MinerWork) SignalDispatcher(ctx context.Context, transferPoint chan types.Coin) {
	defer close(transferPoint)

	for {
		select {
		case <-ctx.Done():
			a.MinerCondition.IsDone.Store(true)
			return

		case <-a.MinerCondition.PauseHandler:
			log.Println("received pause signal")
			a.MinerCondition.mtx.Lock()
			close(a.MinerCondition.PauseMine)
			a.MinerCondition.PauseMine = make(chan struct{})
			a.MinerCondition.IsPaused.Store(true)
			a.MinerCondition.mtx.Unlock()

		case <-a.MinerCondition.StartHandler:
			log.Println("received start signal")
			a.MinerCondition.mtx.Lock()
			close(a.MinerCondition.StartMine)
			a.MinerCondition.StartMine = make(chan struct{})
			a.MinerCondition.IsPaused.Store(false)
			a.MinerCondition.cond.Broadcast()
			a.MinerCondition.mtx.Unlock()

		case <-a.MinerCondition.StopHandler:
			log.Println("received stop signal")
			a.MinerCondition.mtx.Lock()
			close(a.MinerCondition.StopMine)
			a.MinerCondition.StopMine = make(chan struct{})
			a.MinerCondition.IsStopped.Store(true)
			a.MinerCondition.mtx.Unlock()
			return

		case <-a.MinerCondition.WaitWEHand:
			log.Println("received waiting energy signal")
			a.MinerCondition.mtx.Lock()
			close(a.MinerCondition.WaitEnergyMine)
			a.MinerCondition.WaitEnergyMine = make(chan struct{})
			a.MinerCondition.mtx.Unlock()
		}
	}
}
