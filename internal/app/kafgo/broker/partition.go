package broker

import (
	"cmp"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type Partition struct {
	Id            int
	Leader        int
	Followers     []int
	BaseDir       string
	NextOffset    atomic.Int64
	Lock          sync.RWMutex
	ActiveLogFile *os.File
	Segments      []SegmentInfo
}

func (p *Partition) Initialize() error {
	if _, err := os.Stat(p.BaseDir); err != nil {
		if os.IsNotExist(err) {
			os.Mkdir(p.BaseDir, 0655)
		} else {
			return err
		}
	}
	if dirs, err := os.ReadDir(p.BaseDir); err != nil {
		return err
	} else {
		p.Segments = slices.Collect(func(yield func(SegmentInfo) bool) {
			for _, dir := range dirs {
				if !dir.IsDir() && strings.HasSuffix(dir.Name(), ".log") {
					baseName := strings.TrimSuffix(dir.Name(), ".log")
					baseOffset, offsetError := strconv.ParseInt(baseName, 10, 64)
					indexFile, indexError := os.Stat(filepath.Join(p.BaseDir, baseName+".index"))
					if offsetError == nil && indexError == nil {
						if !yield(SegmentInfo{BaseOffset: baseOffset, LogPath: dir.Name(), IndexPath: indexFile.Name()}) {
							return
						}
					}
				}
			}
		})

		slices.SortFunc(p.Segments, func(a SegmentInfo, b SegmentInfo) int {
			return cmp.Compare(a.BaseOffset, b.BaseOffset)
		})

		if len(p.Segments) > 0 {
			lastSegment := p.Segments[len(p.Segments)-1]
			messageCount, err := countMessageIntSegment(lastSegment)
			if err != nil {
				return err
			}
			p.NextOffset.Store(lastSegment.BaseOffset + int64(messageCount))
		}

	}
	if len(p.Segments) <= 0 {
		err := p.newSegment(0)
		if err != nil {
			return err
		}
	} else {
		lastSegment := p.Segments[len(p.Segments)-1]
		err := p.openSegment(lastSegment)
		if err != nil {
			return err
		}
	}

	return nil
}

func (p *Partition) Append(message []byte) (int64, error) {
	p.Lock.Lock()
	defer p.Lock.Unlock()

	var position int64
	currentOffset := p.NextOffset.Load()

	if infos, err := p.ActiveLogFile.Stat(); err != nil {
		return -1, err
	} else {
		if infos.Size() >= (1 << 20) {
			p.newSegment(p.NextOffset.Load())
		} else {
			position = infos.Size()
		}
	}
	_, errWriteSize := p.ActiveLogFile.WriteAt(binary.LittleEndian.AppendUint64(make([]byte, MESSAGE_LENGTH_BYTE_SIZE), uint64(len(message))), io.SeekEnd)
	if errWriteSize != nil {
		return -1, errWriteSize
	}
	_, errWriteMessage := p.ActiveLogFile.WriteAt(message, io.SeekEnd)
	if errWriteMessage != nil {
		return -1, errWriteMessage
	}
	errUpdateIndex := p.updateIndex(currentOffset, position)
	if errUpdateIndex != nil {
		return -1, errUpdateIndex
	}
	p.NextOffset.Add(1)
	return currentOffset, nil
}

func countMessageIntSegment(s SegmentInfo) (int, error) {
	var count int
	buffer := make([]byte, 4)
	f, err := os.Open(s.LogPath)
	if err != nil {
		return -1, err
	}
	defer f.Close()
	for {
		_, readError := f.Read(buffer)
		if readError != nil {
			if errors.Is(readError, io.EOF) {
				break
			} else {
				return -1, readError
			}
		}
		messageSize := binary.LittleEndian.Uint32(buffer)
		f.Seek(int64(messageSize), io.SeekCurrent)
		count++
		if readError != nil {
			break
		}
	}
	return count, nil
}

func (p *Partition) newSegment(baseOffset int64) error {
	baseName := strconv.FormatInt(baseOffset, 10)
	logPath := filepath.Join(p.BaseDir, baseName+".log")
	indexPath := filepath.Join(p.BaseDir, baseName+".index")

	logFile, logError := os.Create(logPath)
	if logError != nil {
		return logError
	}
	indexFile, indexError := os.Create(indexPath)
	if indexError != nil {
		return indexError
	}
	indexFile.Close()
	if p.ActiveLogFile != nil {
		if _, err := p.ActiveLogFile.Stat(); !errors.Is(err, os.ErrClosed) {
			p.ActiveLogFile.Close()
		}
	}
	p.ActiveLogFile = logFile
	segment := SegmentInfo{BaseOffset: baseOffset, LogPath: logPath, IndexPath: indexPath}
	p.Segments = append(p.Segments, segment)
	return nil
}

func (p *Partition) openSegment(segment SegmentInfo) error {
	if p.ActiveLogFile != nil {
		if _, err := p.ActiveLogFile.Stat(); !errors.Is(err, os.ErrClosed) {
			p.ActiveLogFile.Close()
		}
	}

	logFile, logError := os.Open(segment.IndexPath)
	if logError != nil {
		return logError
	}
	p.ActiveLogFile = logFile

	return nil
}

func (p *Partition) updateIndex(currentOffset int64, position int64) error {
	currentSegment := p.Segments[len(p.Segments)-1]
	indexFile, errIndexFile := os.Open(currentSegment.IndexPath)
	if errIndexFile != nil {
		return errIndexFile
	}
	defer indexFile.Close()
	indexFile.Write(binary.LittleEndian.AppendUint64(make([]byte, 8), uint64(currentOffset)))
	indexFile.Write(binary.LittleEndian.AppendUint64(make([]byte, 8), uint64(position)))

	return nil
}

type SegmentInfo struct {
	BaseOffset int64
	LogPath    string
	IndexPath  string
}
