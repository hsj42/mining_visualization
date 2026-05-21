package types

import (
	"sync/atomic"
)

type (
	MinerType string
	Coin      int64
	Energy    int64
)

var ValidMinerTypes = map[MinerType]bool{
	SmallMiner:  true,
	NormalMiner: true,
	StrongMiner: true,
}

const (
	SmallMiner  MinerType = "small_miner"
	NormalMiner MinerType = "normal_miner"
	StrongMiner MinerType = "strong_miner"
)

var (
	MinerIdCounter atomic.Int64
)

func (m MinerType) GetNextId() int64 {
	return MinerIdCounter.Add(1)
}

func (m MinerType) GetCoin() Coin {
	switch m {
	case SmallMiner:
		return 100
	case NormalMiner:
		return 300
	case StrongMiner:
		return 700
	default:
		return 0
	}
}

func (m MinerType) GetEnergy() Energy {
	switch m {
	case SmallMiner:
		return 5
	case NormalMiner:
		return 10
	case StrongMiner:
		return 15
	default:
		return 0
	}
}

func (m MinerType) GetCreditPrice() Coin {
	switch m {
	case SmallMiner:
		return 1300
	case NormalMiner:
		return 2500
	case StrongMiner:
		return 5000
	default:
		return 0
	}
}

func (m MinerType) GetWorkDelay() int64 {
	switch m {
	case SmallMiner:
		return 6
	case NormalMiner:
		return 5
	case StrongMiner:
		return 3
	default:
		return 0
	}
}
