package server

import (
	"errors"
	"modul/company"
	"modul/equipment"
	"modul/miner"
	"net/http"
)

var (
	ErrCreateCompany       = errors.New("failed to create company")
	ErrCreateStore         = errors.New("failed to create store")
	ErrCreateDispatcher    = errors.New("failed to create signal dispatcher")
	ErrFailedMethod        = errors.New("failed request method")
	ErrNilObject           = errors.New("failed, received empty object")
	ErrZeroMiners          = errors.New("failed, you dont have miners for work")
	ErrMiningAlreadyStart  = errors.New("failed, mining already start")
	ErrChannelBlocked      = errors.New("failed, channel is full")
	ErrZeroEnergy          = errors.New("you can't added zero energy")
	ErrUndefinedMinerType  = errors.New("failed delete miners, undefined miner type")
	ErrDeleteMinersByCount = errors.New("failed by you send zero miners for delete")
	ErrAnotherQuerriesType = errors.New("failed parse querry parametrs for miner count")
	ErrDeleteMinersForType = errors.New("failed, you can't delete zero miners")
	ErrAlreadyMining       = errors.New("you already mining start energy")
	ErrSSEnotSupported     = errors.New("failed connect to sse")
	ErrAlreadyPaused       = errors.New("mining already paused")
	ErrAlreadyStart        = errors.New("mining already started")
	ErrAlreadyStopped      = errors.New("mining already stopped")
	ErrClientDisconnected  = errors.New("client disconnect")
)

type ES struct {
	err    error
	status int
}

var ErrorStatuses = map[error]int{
	miner.ErrEnergyTimeout:          http.StatusServiceUnavailable,
	miner.ErrNeedEnergy:             http.StatusServiceUnavailable,
	miner.ErrNotEnoughMiners:        http.StatusNotFound,
	equipment.ErrItemDone:           http.StatusConflict,
	equipment.ErrItemHistoryCreated: http.StatusConflict,
	equipment.ErrNeedMoney:          http.StatusPaymentRequired,
	company.ErrDontHaveMinerByType:  http.StatusNotFound,
	company.ErrZeroRemoveValue:      http.StatusBadRequest,
	ErrCreateCompany:                http.StatusInternalServerError,
	ErrCreateStore:                  http.StatusInternalServerError,
	ErrCreateDispatcher:             http.StatusInternalServerError,
	ErrFailedMethod:                 http.StatusMethodNotAllowed,
	ErrNilObject:                    http.StatusNotFound,
	ErrZeroMiners:                   http.StatusNotFound,
	ErrMiningAlreadyStart:           http.StatusConflict,
	ErrChannelBlocked:               http.StatusServiceUnavailable,
	ErrZeroEnergy:                   http.StatusBadRequest,
	ErrUndefinedMinerType:           http.StatusBadRequest,
	ErrDeleteMinersByCount:          http.StatusBadRequest,
	ErrAnotherQuerriesType:          http.StatusBadRequest,
	ErrDeleteMinersForType:          http.StatusNotFound,
	ErrAlreadyMining:                http.StatusConflict,
	ErrSSEnotSupported:              http.StatusInternalServerError,
	ErrAlreadyPaused:                http.StatusConflict,
	ErrAlreadyStart:                 http.StatusConflict,
	ErrClientDisconnected:           http.StatusNoContent,
	ErrAlreadyStopped:               http.StatusConflict,
}

func GetHTTPStatus(err error, defaultStatus int) int {
	for getError, status := range ErrorStatuses {
		if errors.Is(err, getError) {
			return status
		}
	}

	return defaultStatus
}
