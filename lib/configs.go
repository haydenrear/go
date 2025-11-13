package lib

import (
	"github.com/BurntSushi/toml"
)

type Config struct {
	Server struct {
		Port int
		Host string
	}
	Database struct {
		User     string
		Password string
		Name     string
	}
}

func LoadConfig(name string, out any) error {
	if _, err := toml.DecodeFile(name, out); err != nil {
		return err
	}

	return nil
}
