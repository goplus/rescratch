package archive

func Replay(pub Publication, r PublicationRecord, found bool, err error) (Receipt, bool, error) {
	if err != nil || !found {
		return nil, false, err
	}
	if pub.ProjectID != r.ProjectID || pub.Digest != r.Digest {
		return nil, false, ErrPublicationMismatch
	}
	return r.Receipt, true, nil
}
