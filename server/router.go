package server

import (
	"net/http"
)

func (a *App) RouterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST /mine/create", a.HandleCreateMiners)
	mux.HandleFunc("PATCH /mine/run", a.HandleRunMiners)
	mux.HandleFunc("POST /mine/buy", a.HandleBuyEnergy)
	mux.HandleFunc("PATCH /mine/buy", a.HandleBuyItem)
	mux.HandleFunc("POST /mine/pause", a.HandlePauseMiners)
	mux.HandleFunc("POST /mine/start", a.HandleStartMiners)
	mux.HandleFunc("POST /mine/stop", a.HandleStopMiners)
	mux.HandleFunc("DELETE /mine/{type}", a.HandleDeleteMiners)
	mux.HandleFunc("GET /mine/", a.HandleGetRouter)
	mux.HandleFunc("POST /mine/bust", a.HandlestartEnergy)
	mux.HandleFunc("GET /mine/info", a.HandleProgrammStatus)
}
