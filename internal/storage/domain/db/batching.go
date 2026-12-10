package db

import "context"

// forEachIDBatch splits ids into distinct, order-preserving batches of at most
// queryBatchSize (200) and invokes fn on each batch. Deduplicating prevents
// duplicate rows when an ID appears more than once across batch boundaries, and
// checking ctx.Err() before every batch stops bulk lookups promptly on cancel.
func forEachIDBatch(ctx context.Context, ids []string, fn func(batch []string) error) error {
	unique := distinctIDs(ids)
	for start := 0; start < len(unique); start += queryBatchSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := start + queryBatchSize
		if end > len(unique) {
			end = len(unique)
		}
		if err := fn(unique[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func distinctIDs(ids []string) []string {
	if len(ids) <= 1 {
		return ids
	}
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
