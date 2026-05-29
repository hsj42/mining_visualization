package company

import (
	"fmt"
	"log"
	"modul/miner"
	"modul/types"
)

func (q *CompanyInfo) GetAllMiner() map[int64]*miner.MinerInfo {
	q.mtx.Lock()
	defer q.mtx.Unlock()

	miners := make(map[int64]*miner.MinerInfo, len(q.AllMiners))

	for k, v := range q.AllMiners {
		miners[k] = v
	}

	return miners
}

func (q *CompanyInfo) GetTotalEnergy() types.Energy {
	return types.Energy(q.TotalEnergy.Load())
}

func (q *CompanyInfo) GetTotalCoin() types.Coin {
	return types.Coin(q.TotalCoin.Load())
}

func (q *CompanyInfo) AddEnergy(energy types.Energy) {
	q.TotalEnergy.Add(int64(energy))
}

func (q *CompanyInfo) SpendEnergy(energy types.Energy) {
	q.TotalEnergy.Add(-int64(energy))
}

func (q *CompanyInfo) AddCoin(coin types.Coin) {
	q.TotalCoin.Add(int64(coin))
}

func (q *CompanyInfo) SpendCoin(coin types.Coin) {
	q.TotalCoin.Add(-int64(coin))
}

func (q *CompanyInfo) BuyEnergy(energy types.Energy) error {
	if q.GetTotalCoin() < types.Coin(energy) {
		dto := fmt.Errorf("you dont have coins for buy as much energy, coins: %v, you want %v energy", q.GetTotalCoin(), energy)
		return dto
	}

	q.SpendCoin(types.Coin(energy))
	q.AddEnergy(energy)

	return nil
}

func (q *CompanyInfo) AddMiner(m *miner.MinerInfo) {
	q.mtx.Lock()
	defer q.mtx.Unlock()
	id := m.ID.Load()
	q.AllMiners[id] = m
}

func (q *CompanyInfo) AddCoinToMinerStore(coin types.Coin) {
	q.store.AddCoins(coin)
}

func (q *CompanyInfo) GetMinEnergy() int64 {
	q.mtx.Lock()
	defer q.mtx.Unlock()

	miners := q.GetAllMiner()
	if len(miners) == 0 {
		return 0
	}
	var minEnergy int64
	firstValue := true

	for _, miner := range miners {
		energy := miner.Class.GetEnergy()

		if firstValue {
			minEnergy = int64(energy)
			firstValue = false
		} else if energy < types.Energy(minEnergy) {
			minEnergy = int64(energy)
		}
	}
	return minEnergy
}

func (q *CompanyInfo) CheckEnergy() bool {
	return q.GetMinEnergy() < int64(q.GetTotalEnergy())
}

func (q *CompanyInfo) RemoveAllMinersBytype(minerType types.MinerType) (int, error) {
	q.mtx.Lock()
	defer q.mtx.Unlock()

	var minersForRemoved []int64
	var removed int

	for id, miner := range q.AllMiners {
		if miner.Class == minerType {
			minersForRemoved = append(minersForRemoved, id)
			removed++
		}
	}

	if removed == 0 {
		log.Println(ErrDontHaveMinerByType)
		return 0, ErrDontHaveMinerByType
	}

	for _, id := range minersForRemoved {
		delete(q.AllMiners, id)
	}

	return removed, nil
}

func (q *CompanyInfo) RemoveMinerBYType(minerType types.MinerType, count int) (int, error) {
	q.mtx.Lock()
	defer q.mtx.Unlock()
	if count <= 0 {
		log.Println(ErrZeroRemoveValue)
		return 0, ErrZeroRemoveValue
	}

	var MinersForRemove []int64
	var removed int

	for id, miner := range q.AllMiners {
		if miner.Class == minerType {
			if len(MinersForRemove) <= count {
				MinersForRemove = append(MinersForRemove, id)
				removed++
			}
		}
	}

	if removed == 0 {
		log.Println(ErrDontHaveMinerByType)
		return 0, ErrDontHaveMinerByType
	}

	for _, id := range MinersForRemove {
		delete(q.AllMiners, id)
	}

	return removed, nil
}

func (q *CompanyInfo) GetMinersByType(minerType types.MinerType) int64 {
	var miners int64

	for _, miner := range q.AllMiners {
		if miner.Class == minerType {
			miners++
		}
	}

	return miners
}

func (q *CompanyInfo) TrySpendEnergy(energy types.Energy) bool {
	for {
		current := q.TotalEnergy.Load()
		if current < int64(energy) {
			log.Printf("not enough energy: have %d, need %d", current, energy)
			return false
		}
		if q.TotalEnergy.CompareAndSwap(current, current-int64(energy)) {
			log.Printf("energy spent: %d, remaining: %d", energy, current-int64(energy))
			return true
		}
	}
}
