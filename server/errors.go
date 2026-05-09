package server

import (
	"errors"
	"modul/miner"
)

var (
	ErrCreateCompany       = errors.New("failed to create company")
	ErrCreateStore         = errors.New("failed to create store")
	ErrCreateMiners        = errors.New("failed to create miners")
	ErrCreateController    = errors.New("failed to create channels for controller")
	ErrFailedMethod        = errors.New("failed request method")
	ErrNilObject           = errors.New("failed, received empty object")
	ErrZeroMiners          = errors.New("failed, you dont have miners for work")
	ErrMiningAlreadyStart  = errors.New("failed, mining already start")
	ErrChannelBlocked      = errors.New("failed, channel is full")
	ErrZeroEnergy          = errors.New("you can't added zero energy")
	ErrUndefinedMinerType  = errors.New("failed delete miners, undefined miner type")
	ErrDeleteMinersByCount = errors.New("failed by you you send zero miners for delete")
	ErrAnotherQuerriesType = errors.New("failed parse querry parametrs for miner count")
	ErrDeleteMinersForType = errors.New("failed, you can't delete zero miners")
	ErrAlreadyMining       = errors.New("you already mining start energy")
)

type ES struct {
	err    error
	status int
}

var ErrorStatuses = map[error]int{
	miner.ErrNeedEnergy: 
}
