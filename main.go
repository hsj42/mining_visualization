package main

import (
	"context"
	"fmt"
	"log"
	"modul/company"
	"modul/equipment"
	"modul/miner"
	"modul/server"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	cmd := exec.Command("/cmd", "/c", "cls")
	cmd.Stdout = os.Stdout
	cmd.Run()

	comp := company.NewCompanyInfo()
	if comp == nil {
		log.Println("undefined company package")
		return
	}
	equip := equipment.NewStore(comp)
	if equip == nil {
		log.Println("undefined equip package")
		return
	}
	miner := miner.NewMinerWork(comp)
	if miner == nil {
		log.Println("undemined mine package")
	}

	app, err := server.NewApp(comp, miner, equip)
	if err != nil {
		log.Println(err)
		return
	}

	fmt.Println("hi")

	router := http.NewServeMux()
	app.RouterHandlers(router)

	srv := &http.Server{
		Addr:    ":1042",
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server failed: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	log.Println("shutdown signal received")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	app.Stop()

	log.Println("shutting down HTTP server...")
	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("server forced to shutdown")
	}
	log.Println("graceful shotduwn complete!")
}
