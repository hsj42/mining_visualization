package miner

import (
	"context"
	"log"
	"modul/types"
	"time"
)

func (m *MinerWork) MonitorEnergy(ctx context.Context, miner *MinerInfo, weEnergy <-chan struct{}) error {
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
		return ErrNeedEnergy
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
		pause, start, stop, WEmine := m.minerCondition.GetCHannels()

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
					m.company.AddEnergy(-int64(miner.Class.GetEnergy()))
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
	a.minerCondition.PauseHandler = pause
	a.minerCondition.StartHandler = start
	a.minerCondition.StopHandler = stop
	a.minerCondition.WaitWEHand = WEenergy

	go a.SignalDispatcher(ctx)

	miners := a.company.GetAllMiner()
	if len(miners) == 0 {
		return nil, ErrNotEnoughMiners
	}

	coinTransferPoint := make(chan types.Coin, len(miners))

	for _, miner := range miners {
		for a.minerCondition.isPaused.Load() {
			if a.minerCondition.isStopped.Load() {
				log.Println("miner pool stopped")
				return nil, nil
			}
			time.Sleep(200 * time.Millisecond)
		}
		if a.minerCondition.isStopped.Load() {
			log.Println("miner pool stopped")
			return nil, nil
		}
		if a.minerCondition.isDone.Load() {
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

func (a *MinerWork) SignalDispatcher(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			a.minerCondition.isDone.Store(true)
			return

		case <-a.minerCondition.PauseHandler:
			log.Println("received pause signal")
			a.minerCondition.mtx.Lock()
			close(a.minerCondition.PauseMine)
			a.minerCondition.PauseMine = make(chan struct{})
			a.minerCondition.isPaused.Store(true)
			a.minerCondition.mtx.Unlock()

		case <-a.minerCondition.StartHandler:
			log.Println("received start signal")
			a.minerCondition.mtx.Lock()
			close(a.minerCondition.StartMine)
			a.minerCondition.StartMine = make(chan struct{})
			a.minerCondition.isPaused.Store(false)
			a.minerCondition.mtx.Unlock()

		case <-a.minerCondition.StopHandler:
			log.Println("received stop signal")
			a.minerCondition.mtx.Lock()
			close(a.minerCondition.StopMine)
			a.minerCondition.StopMine = make(chan struct{})
			a.minerCondition.isStopped.Store(true)
			a.minerCondition.mtx.Unlock()

		case <-a.minerCondition.WaitWEHand:
			log.Println("received waiting energy signal")
			a.minerCondition.mtx.Lock()
			close(a.minerCondition.WaitEnergyMine)
			a.minerCondition.WaitEnergyMine = make(chan struct{})
			a.minerCondition.mtx.Unlock()
		}
	}
}
