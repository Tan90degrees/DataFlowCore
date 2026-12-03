package executor

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"math"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
	"github.com/Tan90degrees/DataFlowCore/internal/pdfium"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

const mib = 1 << 20
const ocrMemory = 6 * mib

type pdfLimits struct {
	dpi, pixels, window, ocr, chunk, overlap, items, bytes int
	memory                                                 int64
	wait                                                   time.Duration
	compression                                            png.CompressionLevel
}

func pdfConfig(p model.Object) (pdfLimits, error) {
	var out pdfLimits
	fields := []struct {
		name                   string
		defaultValue, min, max int
		target                 *int
	}{
		{"pdf_dpi", 144, 36, 600, &out.dpi}, {"max_page_pixels", 8_000_000, 1, 50_000_000, &out.pixels},
		{"inflight_pages", 6, 1, 64, &out.window}, {"ocr_workers", 4, 1, 64, &out.ocr},
		{"chunk_size", 512, 16, 32768, &out.chunk}, {"batch_items", 16, 1, 256, &out.items},
	}
	for _, f := range fields {
		v, err := intParameter(p, f.name, f.defaultValue, f.min, f.max)
		if err != nil {
			return out, err
		}
		*f.target = v
	}
	var err error
	overlap := 0
	if out.chunk > 32 {
		overlap = 32
	}
	out.overlap, err = intParameter(p, "overlap", overlap, 0, out.chunk-1)
	if err != nil {
		return out, err
	}
	out.bytes, err = intParameter(p, "batch_bytes", 128*1024, out.chunk*4, 4*mib)
	if err != nil {
		return out, err
	}
	w, err := intParameter(p, "batch_wait_ms", 25, 1, 10000)
	if err != nil {
		return out, err
	}
	out.wait = time.Duration(w) * time.Millisecond
	mem, err := intParameter(p, "page_buffer_mb", 128, 1, 4096)
	out.memory = int64(mem) * mib
	if err != nil {
		return out, err
	}
	switch compression := p["png_compression"]; compression {
	case nil, "fast":
		out.compression = png.BestSpeed
	case "standard":
		out.compression = png.DefaultCompression
	default:
		return out, model.Invalid("png_compression must be fast or standard")
	}
	return out, nil
}

// Each file has one render goroutine and needs at most one encoder workspace.
type encoderBuffer struct{ value *png.EncoderBuffer }

func (b *encoderBuffer) Get() *png.EncoderBuffer      { return b.value }
func (b *encoderBuffer) Put(value *png.EncoderBuffer) { b.value = value }

type pageImage struct {
	page int
	data []byte
	cost int64
}
type recognizedPage struct {
	page int
	text string
}
type chunk struct {
	page, offset int
	text, digest string
}
type batch struct {
	items  []chunk
	reason string
}

type pageBudget struct {
	slots, memory                      *semaphore.Weighted
	pages, bytes, peakPages, peakBytes atomic.Int64
	waitPages, waitBytes               atomic.Int64
}

func (b *pageBudget) acquire(ctx context.Context, amount int64) error {
	started := time.Now()
	if !b.slots.TryAcquire(1) {
		if err := b.slots.Acquire(ctx, 1); err != nil {
			return err
		}
		b.waitPages.Add(time.Since(started).Nanoseconds())
	}
	started = time.Now()
	if !b.memory.TryAcquire(amount) {
		if err := b.memory.Acquire(ctx, amount); err != nil {
			b.slots.Release(1)
			return err
		}
		b.waitBytes.Add(time.Since(started).Nanoseconds())
	}
	peak(&b.peakPages, b.pages.Add(1))
	peak(&b.peakBytes, b.bytes.Add(amount))
	return nil
}
func peak(target *atomic.Int64, value int64) {
	for old := target.Load(); value > old; old = target.Load() {
		if target.CompareAndSwap(old, value) {
			return
		}
	}
}
func (b *pageBudget) releaseBytes(amount int64) { b.bytes.Add(-amount); b.memory.Release(amount) }
func (b *pageBudget) releasePage()              { b.releaseBytes(ocrMemory); b.pages.Add(-1); b.slots.Release(1) }

func streamPDF(ctx context.Context, in Input, _ map[string]model.Object) (model.Object, error) {
	lim, err := pdfConfig(in.Parameters)
	if err != nil {
		return nil, err
	}
	infer, err := inferenceConfig(in)
	if err != nil {
		return nil, err
	}
	if in.Resources != nil && lim.memory >= int64(in.Resources.Memory)*mib {
		return nil, model.Invalid("page_buffer_mb must be below the index step memory reservation")
	}
	document, err := stringParameter(in.Parameters, "document_id", in.Path, true)
	if err != nil {
		return nil, err
	}
	name, err := stringParameter(in.Parameters, "index_path", "page-index.sqlite", true)
	if err != nil {
		return nil, err
	}
	output, err := model.UnderRoot(in.Root, name)
	if err != nil {
		return nil, err
	}
	version, err := model.Fingerprint(model.Object{"format": "pdf-page-go-v1", "input_sha256": in.SHA, "pdf_dpi": lim.dpi, "ocr_profile": infer.ocrProfile, "ocr_model": infer.ocrModel, "ocr_prompt": infer.prompt, "chunk_size": lim.chunk, "overlap": lim.overlap, "embedding_profile": infer.embedProfile, "embedding_model": infer.embedModel})
	if err != nil {
		return nil, err
	}
	doc, err := pdfium.Open(in.Runtime.PDFLibrary, in.Path)
	if err != nil {
		return nil, PermanentError(err.Error())
	}
	defer doc.Close()
	index, err := openVectorIndex(ctx, output, document, version)
	if err != nil {
		return nil, err
	}
	defer index.db.Close()
	budget := &pageBudget{slots: semaphore.NewWeighted(int64(lim.window)), memory: semaphore.NewWeighted(lim.memory)}
	images := make(chan pageImage)
	recognized := make(chan recognizedPage)
	batches := make(chan batch)
	g, ctx := errgroup.WithContext(ctx)
	started := time.Now()
	var renderTime, encodeTime, writeTime time.Duration
	var ocrTime atomic.Int64
	g.Go(func() error {
		defer close(images)
		encoder := png.Encoder{CompressionLevel: lim.compression, BufferPool: &encoderBuffer{}}
		var bitmap *image.RGBA
		var reservedBitmapBytes int64
		defer func() {
			if reservedBitmapBytes > 0 {
				budget.releaseBytes(reservedBitmapBytes)
			}
		}()
		for page := 0; page < doc.Count; page++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			w, h, err := doc.Size(page, lim.dpi, lim.pixels)
			if err != nil {
				return PermanentError(err.Error())
			}
			cost := int64(w)*int64(h)*24 + ocrMemory
			if cost > lim.memory {
				return PermanentError(fmt.Sprintf("PDF page %d exceeds page_buffer_mb", page+1))
			}
			size := image.Rect(0, 0, w, h)
			if bitmap != nil && bitmap.Rect != size {
				bitmap = nil
				budget.releaseBytes(reservedBitmapBytes)
				reservedBitmapBytes = 0
			}
			if err = budget.acquire(ctx, cost-reservedBitmapBytes); err != nil {
				return err
			}
			if bitmap == nil {
				bitmap = image.NewRGBA(size)
				reservedBitmapBytes = int64(len(bitmap.Pix))
			}
			stageStart := time.Now()
			if err = doc.Render(page, bitmap); err != nil {
				return PermanentError(err.Error())
			}
			renderTime += time.Since(stageStart)
			stageStart = time.Now()
			var content bytes.Buffer
			if err = encoder.Encode(&content, bitmap); err != nil {
				return err
			}
			encodeTime += time.Since(stageStart)

			select {
			case images <- pageImage{page, content.Bytes(), cost - reservedBitmapBytes}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	var ocr sync.WaitGroup
	for range min(lim.ocr, lim.window, in.Runtime.OCRLimit) {
		ocr.Add(1)
		g.Go(func() error {
			defer ocr.Done()
			for img := range images {
				requestStart := time.Now()
				text, err := infer.recognize(ctx, img.data)
				ocrTime.Add(time.Since(requestStart).Nanoseconds())
				if err != nil {
					return err
				}
				img.data = nil
				budget.releaseBytes(img.cost - ocrMemory)
				select {
				case recognized <- recognizedPage{img.page, text}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		})
	}
	g.Go(func() error { ocr.Wait(); close(recognized); return nil })
	var completed atomic.Int64
	g.Go(func() error {
		defer close(batches)
		return formBatches(ctx, recognized, batches, lim, func() {
			pages := completed.Add(1)
			budget.releasePage()
			in.Report(int(pages), doc.Count, "OCR pages split")
		})
	})
	flushes := map[string]int{"items": 0, "bytes": 0, "timeout": 0, "eof": 0}
	chunks, inserted := 0, 0
	var first any
	g.Go(func() error {
		for b := range batches {
			writeStart := time.Now()
			n, err := index.write(ctx, b.items, infer.embeddings)
			writeTime += time.Since(writeStart)
			if err != nil {
				return err
			}
			flushes[b.reason]++
			inserted += n
			for _, item := range b.items {
				if item.offset >= 0 {
					chunks++
				}
			}
			if first == nil && chunks > 0 {
				first = time.Since(started).Seconds()
			}
		}
		return nil
	})
	if err = g.Wait(); err != nil {
		return nil, err
	}
	return model.Object{"document_id": document, "version": version, "input_sha256": in.SHA, "pages": doc.Count, "chunks": chunks, "stream": model.Object{
		"pages_rendered": doc.Count, "pages_recognized": completed.Load(), "chunks_committed": chunks, "chunks_inserted": inserted,
		"first_commit_seconds": first, "batch_flushes": flushes, "peak_inflight_pages": budget.peakPages.Load(), "peak_reserved_page_bytes": budget.peakBytes.Load(),
		"stage_seconds":               model.Object{"render": renderTime.Seconds(), "png_encode": encodeTime.Seconds(), "ocr": float64(ocrTime.Load()) / 1e9, "embedding_and_write": writeTime.Seconds()},
		"page_admission_wait_seconds": model.Object{"inflight_pages": float64(budget.waitPages.Load()) / 1e9, "page_bytes": float64(budget.waitBytes.Load()) / 1e9},
	}}, nil
}

func formBatches(ctx context.Context, pages <-chan recognizedPage, out chan<- batch, lim pdfLimits, release func()) error {
	current := make([]chunk, 0, lim.items)
	nbytes := 0
	var timer *time.Timer
	var tick <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	flush := func(reason string) error {
		if len(current) == 0 {
			return nil
		}
		if timer != nil {
			timer.Stop()
		}
		tick = nil
		select {
		case out <- batch{current, reason}:
		case <-ctx.Done():
			return ctx.Err()
		}
		current = make([]chunk, 0, lim.items)
		nbytes = 0
		return nil
	}
	push := func(c chunk) error {
		if len(c.text)+nbytes > lim.bytes {
			if err := flush("bytes"); err != nil {
				return err
			}
		}
		if len(current) == 0 {
			if timer == nil {
				timer = time.NewTimer(lim.wait)
			} else {
				timer.Reset(lim.wait)
			}
			tick = timer.C
		}
		current = append(current, c)
		nbytes += len(c.text)
		if len(current) == lim.items {
			return flush("items")
		}
		if nbytes == lim.bytes {
			return flush("bytes")
		}
		select {
		case <-tick:
			return flush("timeout")
		default:
			return ctx.Err()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick:
			if err := flush("timeout"); err != nil {
				return err
			}
		case page, ok := <-pages:
			if !ok {
				return flush("eof")
			}
			digest := model.Digest([]byte(page.text))
			runes := []rune(page.text)
			if len(runes) == 0 {
				if err := push(chunk{page.page, -1, "", digest}); err != nil {
					return err
				}
			} else {
				for start := 0; start < len(runes); start += lim.chunk - lim.overlap {
					end := min(len(runes), start+lim.chunk)
					if err := push(chunk{page.page, start, string(runes[start:end]), digest}); err != nil {
						return err
					}
					if end == len(runes) {
						break
					}
				}
			}
			release()
		}
	}
}

type vectorIndex struct {
	db                *sql.DB
	document, version string
}

func openVectorIndex(ctx context.Context, path, document, version string) (vectorIndex, error) {
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=5000&_txlock=immediate"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return vectorIndex{}, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS page_ocr (document TEXT, version TEXT, page INTEGER, sha256 TEXT NOT NULL, PRIMARY KEY(document,version,page)) WITHOUT ROWID;
 CREATE TABLE IF NOT EXISTS page_vectors (document TEXT, version TEXT, page INTEGER, offset INTEGER, text TEXT NOT NULL, vector TEXT NOT NULL, PRIMARY KEY(document,version,page,offset)) WITHOUT ROWID;`)
	if err != nil {
		db.Close()
		return vectorIndex{}, err
	}
	return vectorIndex{db, document, version}, nil
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (i vectorIndex) verify(ctx context.Context, q querier, page int, digest string) (bool, error) {
	var old string
	err := q.QueryRowContext(ctx, "SELECT sha256 FROM page_ocr WHERE document=? AND version=? AND page=?", i.document, i.version, page).Scan(&old)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if old != digest {
		return false, PermanentError("OCR changed for an indexed page; use a new ocr_profile")
	}
	return true, nil
}
func (i vectorIndex) exists(ctx context.Context, q querier, c chunk) (bool, error) {
	var one int
	err := q.QueryRowContext(ctx, "SELECT 1 FROM page_vectors WHERE document=? AND version=? AND page=? AND offset=?", i.document, i.version, c.page, c.offset).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
func (i vectorIndex) write(ctx context.Context, batch []chunk, embed func(context.Context, []string) ([][]float64, error)) (int, error) {
	pages := map[int]string{}
	missing := []chunk{}
	texts := []string{}
	newPage := false
	for _, c := range batch {
		pages[c.page] = c.digest
	}
	for page, digest := range pages {
		exists, err := i.verify(ctx, i.db, page, digest)
		if err != nil {
			return 0, err
		}
		newPage = newPage || !exists
	}
	for _, c := range batch {
		if c.offset < 0 {
			continue
		}
		exists, err := i.exists(ctx, i.db, c)
		if err != nil {
			return 0, err
		}
		if !exists {
			missing = append(missing, c)
			texts = append(texts, c.text)
		}
	}
	if len(missing) == 0 && !newPage {
		return 0, nil
	}
	var vectors [][]float64
	if len(missing) > 0 {
		var err error
		vectors, err = embed(ctx, texts)
		if err != nil {
			return 0, err
		}
	}
	tx, err := i.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	for page, digest := range pages {
		exists, err := i.verify(ctx, tx, page, digest)
		if err != nil {
			return 0, err
		}
		if !exists {
			if _, err = tx.ExecContext(ctx, "INSERT INTO page_ocr VALUES (?,?,?,?)", i.document, i.version, page, digest); err != nil {
				return 0, err
			}
		}
	}
	inserted := 0
	for j, c := range missing {
		value, err := json.Marshal(vectors[j])
		if err != nil {
			return 0, err
		}
		stat, err := tx.ExecContext(ctx, "INSERT INTO page_vectors VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING", i.document, i.version, c.page, c.offset, c.text, string(value))
		if err != nil {
			return 0, err
		}
		rows, err := stat.RowsAffected()
		if err != nil {
			return 0, err
		}
		inserted += int(rows)
	}
	return inserted, tx.Commit()
}

func fixtureVector(text string) []float64 {
	hash := []byte(model.Digest([]byte(text)))
	raw := make([]float64, 32)
	total := 0.0
	for j := range raw {
		char := func(c byte) int {
			if c <= '9' {
				return int(c - '0')
			}
			return int(c-'a') + 10
		}
		raw[j] = float64(char(hash[2*j])*16+char(hash[2*j+1])-128) / 128
		total += raw[j] * raw[j]
	}
	if total != 0 {
		for j := range raw {
			raw[j] /= math.Sqrt(total)
		}
	}
	return raw
}
