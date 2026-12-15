package web

import "net/http"

func (s *server) trends(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, idErr := positiveID(r.PathValue("projectId"))
	params, err := queryValues(r, "days")
	days := 7
	if params.Has("days") {
		switch params.Get("days") {
		case "7":
		case "30":
			days = 30
		case "90":
			days = 90
		default:
			days = 0
		}
	}
	if idErr != nil || err != nil || days == 0 {
		writeError(w, r, 400, "INVALID_ARGUMENT", "expected a positive projectId and days=7, 30 or 90")
		return
	}
	if s.discussion == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	result, err := s.discussion.GetTrends(r.Context(), id, days)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
