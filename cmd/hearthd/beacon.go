package main

import (
	"github.com/NordSteph/hearth/internal/beacon"
	"github.com/NordSteph/hearth/internal/config"
)

// newBeacon создаёт LAN-маяк из секции туннеля конфига (фаза 3, задача 5).
// beacon_port валидируется config.Load; если конфиг собран вручную и порт
// не задан (0), маяк берёт дефолтный порт из beacon.DefaultPort.
func newBeacon(cfg *config.Config) *beacon.Beacon {
	var opts []beacon.Option
	if cfg.Tunnel.BeaconPort > 0 {
		opts = append(opts, beacon.WithPort(cfg.Tunnel.BeaconPort))
	}
	return beacon.New(opts...)
}
