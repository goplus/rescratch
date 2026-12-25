package historyhttp

import "database/sql"

type Service struct {
	DB          *sql.DB
	MaxProjects int
	Workers     int
	RPS         float64
}
