package meta

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

var attemptID = regexp.MustCompile(`^(?:[a-f0-9]{32}|[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})$`)

func (s *Store) Clean(ctx context.Context, root string, days float64, limit int, apply bool) (model.Object, error) {
	if !(days >= 1 && days <= 36500) || limit < 1 || limit > 10000 {
		return nil, model.Invalid("invalid retention days or limit")
	}
	path := filepath.Join(root, "outputs")
	data, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer data.Close()
	var outputs *os.Root
	stat, err := data.Lstat("outputs")
	if err == nil {
		if !stat.IsDir() {
			return nil, model.Invalid("output root must be a directory")
		}
		outputs, err = data.OpenRoot("outputs")
		if err != nil {
			return nil, err
		}
		defer outputs.Close()
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	q := s.read(ctx)
	now, err := q.now()
	if err != nil {
		return nil, err
	}
	rows, err := q.rows(`SELECT a.id,a.task_id FROM attempts a JOIN tasks t ON t.id=a.task_id
 WHERE a.state IN ('FAILED','CANCELLED','LOST') AND a.finished_at < ?
 AND t.state IN ('SUCCEEDED','FAILED','CANCELLED')
 AND NOT EXISTS (SELECT 1 FROM attempt_cleanup c WHERE c.attempt_id=a.id)
 ORDER BY a.finished_at,a.id LIMIT ?`, math.Max(0, now-days*86400), limit)
	if err != nil {
		return nil, err
	}
	candidates := []model.Object{}
	for _, row := range rows {
		tid, aid := text(row["task_id"]), text(row["id"])
		if !attemptID.MatchString(tid) || !attemptID.MatchString(aid) {
			return nil, model.Invalid("invalid identity in cleanup metadata")
		}
		target := filepath.Join(path, tid, aid)
		status, err := s.cleanAttempt(ctx, outputs, tid, aid, target, apply)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, model.Object{"task_id": tid, "attempt_id": aid, "path": target, "status": status})
	}
	return model.Object{"dry_run": !apply, "retention_days": days, "candidates": candidates}, nil
}
func (s *Store) cleanAttempt(ctx context.Context, outputs *os.Root, tid, aid, target string, apply bool) (string, error) {
	expression := "json_extract(result,'$.output_dir')"
	if s.postgres {
		expression = "result::jsonb->>'output_dir'"
	}
	referenced, err := s.read(ctx).one("SELECT id FROM tasks WHERE ("+expression+")=? LIMIT 1", target)
	if err != nil {
		return "", err
	}
	if referenced != nil {
		return "protected_reference", nil
	}
	status, err := removeAttempt(outputs, tid, aid, apply)
	if err != nil {
		return "", err
	}
	if apply && (status == "absent" || status == "removed") {
		err = s.write(ctx, func(q req) error {
			now, err := q.now()
			if err != nil {
				return err
			}
			return q.run("INSERT INTO attempt_cleanup VALUES (?,?) ON CONFLICT(attempt_id) DO NOTHING", aid, now)
		})
	}
	return status, err
}
func removeAttempt(outputs *os.Root, tid, aid string, apply bool) (string, error) {
	if outputs == nil {
		return "absent", nil
	}
	parent, err := outputs.Lstat(tid)
	if errors.Is(err, fs.ErrNotExist) {
		return "absent", nil
	}
	if err != nil {
		return "", err
	}
	if parent.Mode()&fs.ModeSymlink != 0 {
		return "protected_symlink", nil
	}
	if !parent.IsDir() {
		return "protected_non_directory", nil
	}
	task, err := outputs.OpenRoot(tid)
	if err != nil {
		return "", err
	}
	defer task.Close()
	entry, err := task.Lstat(aid)
	if errors.Is(err, fs.ErrNotExist) {
		return "absent", nil
	}
	if err != nil {
		return "", err
	}
	if entry.Mode()&fs.ModeSymlink != 0 {
		return "protected_symlink", nil
	}
	if !entry.IsDir() {
		return "protected_non_directory", nil
	}
	if !apply {
		return "eligible", nil
	}
	return "removed", task.RemoveAll(aid)
}
