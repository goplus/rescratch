package archive

import "context"

func Replay(pub Publication, r PublicationRecord, found bool, err error) (Receipt, bool, error) {
	if err != nil || !found {
		return nil, false, err
	}
	if pub.ProjectID != r.ProjectID || pub.Digest != r.Digest {
		return nil, false, ErrPublicationMismatch
	}
	return r.Receipt, true, nil
}

type publicationStore interface {
	Lookup(context.Context, PublicationKey) (PublicationRecord, bool, error)
	Execute(context.Context, Publication) (Receipt, bool, error)
}

func Publish(ctx context.Context, store publicationStore, pub Publication) (Receipt, bool, error) {
	record, found, err := store.Lookup(ctx, pub.Key)
	receipt, found, err := Replay(pub, record, found, err)
	if err != nil || found {
		return receipt, false, err
	}
	return store.Execute(ctx, pub)
}
