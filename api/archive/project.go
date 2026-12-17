package archive

import "time"

type Metrics struct {
	Views     *int64 `json:"views"`
	Loves     *int64 `json:"loves"`
	Favorites *int64 `json:"favorites"`
	Remixes   *int64 `json:"remixes"`
	Comments  *int64 `json:"comments"`
}
type Metadata struct {
	ID           int64   `json:"id"`
	Public       *bool   `json:"public"`
	Title        *string `json:"title"`
	Description  *string `json:"description"`
	Instructions *string `json:"instructions"`
	History      struct {
		Created  *time.Time `json:"created"`
		Modified *time.Time `json:"modified"`
		Shared   *time.Time `json:"shared"`
	} `json:"history"`
	Author struct {
		ID              *int64  `json:"id"`
		Username        *string `json:"username"`
		AvatarAvailable bool    `json:"avatarAvailable,omitempty"`
	} `json:"author"`
	Remix *struct {
		Parent *int64 `json:"parent"`
		Root   *int64 `json:"root"`
	} `json:"remix,omitempty"`
}
