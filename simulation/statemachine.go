package simulation

import (
	"context"
)

const prefixSM = "sm/" // sm/<key>

type smRepo struct {
	disk *disk
}

func (r *smRepo) Set(_ context.Context, key, value string) error {
	r.disk.write().Put(prefixSM+key, []byte(value)) // synced by the driver
	return nil
}

func (r *smRepo) Get(_ context.Context, key string) (string, error) {
	b, ok := r.disk.read().Get(prefixSM + key)
	if !ok {
		return "", nil
	}
	return string(b), nil
}
