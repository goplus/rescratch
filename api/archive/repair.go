package archive

import (
	"context"
	"errors"
	"net/http"
	"regexp"
)

var assetFile = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)

// HasAsset checks the reference and object without starting a fetch.
func (c WorkClient) HasAsset(ctx context.Context, id int64, version, name string) (bool, error) {
	if id <= 0 || !ValidWorkVersion(version) || !assetFile.MatchString(name) {
		return false, errors.New("invalid asset reference")
	}
	var present bool
	err := c.call(ctx, id, http.MethodGet, "/versions/"+version+"/assets/"+name, nil, &present)
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) && status.HTTPStatus() == http.StatusNotFound {
		return false, nil
	}
	return present, err
}
