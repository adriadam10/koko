package proxy

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	storage "github.com/jumpserver/koko/pkg/proxy/recorderstorage"

	"github.com/jumpserver-dev/sdk-go/model"
	"github.com/jumpserver-dev/sdk-go/service"
	"github.com/jumpserver/koko/pkg/asciinema"
	"github.com/jumpserver/koko/pkg/common"
	"github.com/jumpserver/koko/pkg/config"
	"github.com/jumpserver/koko/pkg/logger"
	"github.com/jumpserver/koko/pkg/replay"
)

type CommandRecorder struct {
	sessionID string
	storage   CommandStorage

	queue  chan *model.Command
	closed chan struct{}

	jmsService *service.JMService
}

func (c *CommandRecorder) Record(command *model.Command) {
	c.queue <- command
}

func (c *CommandRecorder) End() {
	select {
	case <-c.closed:
		return
	default:
	}
	close(c.closed)
}

func (c *CommandRecorder) record() {
	cmdList := make([]*model.Command, 0, 10)
	notificationList := make([]*model.Command, 0, 10)
	maxRetry := 0
	logger.Infof("Session %s: Command recorder start", c.sessionID)
	defer logger.Infof("Session %s: Command recorder close", c.sessionID)
	tick := time.NewTicker(time.Second * 10)
	defer tick.Stop()
	for {
		select {
		case <-c.closed:
			// End may race with the worker receiving the final queued commands.
			// Drain them before deciding that the recording is complete.
			for len(c.queue) > 0 {
				command := <-c.queue
				cmdList = append(cmdList, command)
				if command.RiskLevel >= model.WarningLevel && command.RiskLevel < model.ReviewAccept {
					notificationList = append(notificationList, command)
				}
			}
			if len(cmdList) == 0 {
				return
			}
		case p, ok := <-c.queue:
			if !ok {
				return
			}
			if p.RiskLevel >= model.WarningLevel && p.RiskLevel < model.ReviewAccept {
				notificationList = append(notificationList, p)
				logger.Debugf("Session %s: command notify %d", c.sessionID, p.RiskLevel)
			}
			cmdList = append(cmdList, p)
			if len(cmdList) < 5 {
				continue
			}
		case <-tick.C:
			if len(cmdList) == 0 {
				continue
			}
		}
		if len(notificationList) > 0 {
			if err := c.jmsService.NotifyCommand(notificationList); err == nil {
				logger.Debugf("Session %s: %d command notify success", c.sessionID, len(notificationList))
				notificationList = notificationList[:0]
			} else {
				logger.Errorf("Session %s: command notify err: %s", c.sessionID, err)
			}
		}
		err := c.storage.BulkSave(cmdList)
		if err != nil && c.storage.TypeName() != "server" {
			logger.Warnf("Session %s: Switch default command storage save.", c.sessionID)
			err = c.jmsService.PushSessionCommand(cmdList)
		}
		if err == nil {
			cmdList = cmdList[:0]
			maxRetry = 0
			continue
		}
		if err != nil {
			logger.Errorf("Session %s: command bulk save err: %s", c.sessionID, err)
		}

		if maxRetry > 5 {
			cmdList = cmdList[1:]
		}
		maxRetry++
	}
}

const dateTimeFormat = "2006-01-02"

func NewReplayRecord(sid string, jmsService *service.JMService,
	storage ReplayStorage, info *ReplyInfo) (*ReplyRecorder, error) {
	recorder := &ReplyRecorder{
		SessionID:  sid,
		jmsService: jmsService,
		storage:    storage,
	}

	if recorder.isNullStorage() {
		return recorder, nil
	}
	if !filepath.IsLocal(sid) || sid == "." || sid != filepath.Base(sid) {
		recorder.err = fmt.Errorf("invalid replay session ID %q", sid)
		return recorder, recorder.err
	}
	today := info.TimeStamp.UTC().Format(dateTimeFormat)
	replayRootDir := config.GetConf().ReplayFolderPath
	sessionReplayDirPath := filepath.Join(replayRootDir, today, sid)
	err := os.MkdirAll(filepath.Dir(sessionReplayDirPath), 0700)
	if err == nil {
		err = os.Mkdir(sessionReplayDirPath, 0700)
	}
	if err != nil {
		logger.Errorf("Create dir %s error: %s\n", sessionReplayDirPath, err)
		recorder.err = err
		return recorder, err
	}
	recorder.dir = sessionReplayDirPath
	if err = replay.SaveSessionLabels(recorder.dir, info.Session); err == nil {
		recorder.parts, err = asciinema.NewPartWriter(recorder.dir, config.GetConf().ReplayMaxSize,
			func(f *os.File) io.Writer { return newReplayWriter(f, sid) },
			asciinema.WithHeight(info.Height), asciinema.WithWidth(info.Width), asciinema.WithTimestamp(info.TimeStamp))
	}
	if err != nil {
		_ = os.RemoveAll(recorder.dir)
		recorder.err = err
		if _, reportErr := jmsService.SessionReplayFailed(sid, model.SessionReplayErrCreatedFailed); reportErr != nil {
			logger.Errorf("Session[%s] report replay creation failure: %v", sid, reportErr)
		}
	}
	return recorder, err
}

type ReplyRecorder struct {
	SessionID       string
	jmsService      *service.JMService
	storage         ReplayStorage
	dir             string
	parts           *asciinema.PartWriter
	err             error
	mu              sync.Mutex
	recorded, ended bool
}

func (r *ReplyRecorder) isNullStorage() bool {
	return r.storage.TypeName() == "null" || r.err != nil
}

func (r *ReplyRecorder) Record(p []byte) {
	if r.isNullStorage() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(p) == 0 || r.ended {
		return
	}
	r.recorded = true
	if err := r.parts.WriteOutput(time.Now(), p); err != nil {
		logger.Errorf("Session %s write replay: %v", r.SessionID, err)
	}
}

func (r *ReplyRecorder) End() {
	if r.isNullStorage() {
		r.recordLifecycleLog(model.ReplayUploadFailure, string(model.ReasonErrNullStorage))
		return
	}
	r.mu.Lock()
	if r.ended {
		r.mu.Unlock()
		return
	}
	r.ended = true
	err := r.parts.Close()
	recorded := r.recorded
	r.mu.Unlock()
	if err != nil {
		logger.Errorf("Session %s close replay: %v", r.SessionID, err)
		r.recordLifecycleLog(model.ReplayUploadFailure, err.Error())
		return
	}
	if !recorded {
		_ = os.RemoveAll(r.dir)
		return
	}
	go r.uploadReplay()
}

func (r *ReplyRecorder) uploadReplay() {
	dir := r.dir
	r.recordLifecycleLog(model.ReplayUploadStart, "")
	upload := func(backend ReplayStorage) (int64, error) {
		var size int64
		var err error
		for i := 0; i < 4; i++ {
			size, err = replay.Upload(dir, backend.Upload)
			if err == nil {
				break
			}
		}
		return size, err
	}
	size, err := upload(r.storage)
	if err != nil && r.storage.TypeName() != "server" {
		size, err = upload(storage.ServerStorage{StorageType: "server", JmsService: r.jmsService})
	}
	if err == nil {
		_, err = r.jmsService.FinishReplyWithSize(r.SessionID, size)
	}
	if err != nil {
		logger.Errorf("Session %s upload replay: %v", r.SessionID, err)
		r.recordLifecycleLog(model.ReplayUploadFailure, err.Error())
		_, _ = r.jmsService.SessionReplayFailed(r.SessionID, model.SessionReplayErrUploadFailed)
		return
	}
	r.recordLifecycleLog(model.ReplayUploadSuccess, "")
	_ = os.RemoveAll(dir)
}

func (r *ReplyRecorder) recordLifecycleLog(event model.LifecycleEvent, reason string) {
	eventLog := model.SessionLifecycleLog{Reason: reason}
	if err := r.jmsService.RecordSessionLifecycleLog(r.SessionID, event, eventLog); err != nil {
		logger.Errorf("Update session %s activity log %s failed: %s", r.SessionID, event, err)
	}
}

type ReplyInfo struct {
	Session   *model.Session
	Width     int
	Height    int
	TimeStamp time.Time
}

func NewFTPFileRecord(jmsService *service.JMService, storage FTPFileStorage, maxStore int64) *FTPFileRecorder {
	recorder := &FTPFileRecorder{
		jmsService:   jmsService,
		storage:      storage,
		TargetPrefix: FtpTargetPrefix,
		MaxFileSize:  maxStore,
		ftpLogMap:    make(map[string]*FTPFileInfo),
	}
	return recorder
}

const FtpTargetPrefix = "FTP_FILES"

type FTPFileRecorder struct {
	jmsService *service.JMService
	storage    FTPFileStorage

	TargetPrefix string
	MaxFileSize  int64

	ftpLogMap map[string]*FTPFileInfo

	lock sync.RWMutex
}

func (r *FTPFileRecorder) removeFTPFile(id string) {
	r.lock.Lock()
	defer r.lock.Unlock()
	delete(r.ftpLogMap, id)
}

func (r *FTPFileRecorder) getFTPFile(id string) *FTPFileInfo {
	r.lock.RLock()
	defer r.lock.RUnlock()
	return r.ftpLogMap[id]
}

func (r *FTPFileRecorder) setFTPFile(id string, info *FTPFileInfo) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.ftpLogMap[id] = info
}

func (r *FTPFileRecorder) CreateFTPFileInfo(logData *model.FTPLog) (info *FTPFileInfo, err error) {
	info = &FTPFileInfo{
		ftpLog: logData,

		maxWrittenSize: r.MaxFileSize,
	}
	today := info.ftpLog.DateStart.UTC().Format(dateTimeFormat)
	ftpFileRootDir := config.GetConf().FTPFileFolderPath
	ftpFileDirPath := filepath.Join(ftpFileRootDir, today)
	err = common.EnsureDirExist(ftpFileDirPath)
	if err != nil {
		logger.Errorf("Create dir %s error: %s\n", ftpFileDirPath, err)
		return nil, err
	}
	absFilePath := filepath.Join(ftpFileDirPath, logData.ID)
	storageTargetName := strings.Join([]string{FtpTargetPrefix, today, logData.ID}, "/")
	info.absFilePath = absFilePath
	info.Target = storageTargetName
	fd, err := os.OpenFile(info.absFilePath, os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		logger.Errorf("Create FTP file %s error: %s\n", absFilePath, err)
		return nil, err
	}
	logger.Debugf("Create or open FTP file %s", absFilePath)
	info.fd = fd
	r.setFTPFile(logData.ID, info)
	return info, nil
}

func (r *FTPFileRecorder) FinishFTPFile(id string) {
	info := r.getFTPFile(id)
	if info == nil {
		return
	}
	if info.discarded {
		r.removeFTPFile(id)
		return
	}
	_ = info.Close()
	go r.UploadFile(3, id)
}

func (r *FTPFileRecorder) DiscardFTPFile(id string) {
	info := r.getFTPFile(id)
	if info == nil {
		return
	}
	_ = info.Close()
	if err := os.Remove(info.absFilePath); err != nil && !os.IsNotExist(err) {
		logger.Errorf("Remove incomplete FTP file %s failed: %s", id, err)
	}
	r.removeFTPFile(id)
}

func (r *FTPFileRecorder) Record(ftpLog *model.FTPLog, reader io.Reader) (err error) {
	if r.isNullStorage() {
		return
	}
	info := r.getFTPFile(ftpLog.ID)
	if info == nil {
		info, err = r.CreateFTPFileInfo(ftpLog)
	}
	if err != nil {
		return err
	}
	if err1 := info.WriteFromReader(reader); err1 != nil {
		logger.Errorf("FTP file %s write err: %s", ftpLog.ID, err1)
	}
	_ = info.Close()
	go r.UploadFile(3, ftpLog.ID)
	return
}

func (r *FTPFileRecorder) ChunkedRecord(ftpLog *model.FTPLog, readerAt io.ReaderAt, offset, totalSize int64) (err error) {
	if r.isNullStorage() {
		return
	}
	info := r.getFTPFile(ftpLog.ID)
	if info != nil && info.discarded {
		return nil
	}
	if offset < 0 || totalSize < 0 {
		return fmt.Errorf("invalid FTP file recording range: offset=%d, size=%d", offset, totalSize)
	}
	limit := r.MaxFileSize
	if info != nil {
		limit = min(limit, info.maxWrittenSize)
	}
	if limit <= 0 || (totalSize > 0 && (offset >= limit || totalSize >= limit-offset)) {
		logger.Errorf("FTP file %s is exceeds the max limit and discard it", ftpLog.ID)
		r.DiscardFTPFile(ftpLog.ID)
		// Retain rejection until Finish so later chunks cannot recreate a partial recording.
		r.setFTPFile(ftpLog.ID, &FTPFileInfo{ftpLog: ftpLog, discarded: true})
		return nil
	}
	if info == nil {
		info, err = r.CreateFTPFileInfo(ftpLog)
	}
	if err != nil {
		return err
	}

	if info.isExceedWrittenSize() || totalSize >= info.maxWrittenSize {
		logger.Errorf("FTP file %s is exceeds the max limit and discard it", ftpLog.ID)
		return nil
	}

	if err := common.ChunkedFileTransfer(info.fd, readerAt, offset, totalSize); err != nil {
		logger.Errorf("FTP file %s write err: %s", ftpLog.ID, err)
		return err
	}
	return
}

func (r *FTPFileRecorder) isNullStorage() bool {
	return r.storage.TypeName() == "null" || r.MaxFileSize == 0
}

func (r *FTPFileRecorder) exceedFileMaxSize(info *FTPFileInfo) bool {
	stat, err := os.Stat(info.absFilePath)
	if err == nil {
		if stat.Size() >= r.MaxFileSize {
			return true
		}
	}
	return false
}

func (r *FTPFileRecorder) UploadFile(maxRetry int, ftpLogId string) {
	if r.isNullStorage() {
		return
	}
	info := r.getFTPFile(ftpLogId)
	if info == nil {
		logger.Errorf("FTP file %s not found", ftpLogId)
		return
	}
	// Release metadata after retries and fallback; retain failed files for recovery.
	defer r.removeFTPFile(ftpLogId)
	if !common.FileExists(info.absFilePath) {
		logger.Infof("FTP file not found: %s", info.absFilePath)
		return
	}
	if r.exceedFileMaxSize(info) {
		logger.Info("FTP file is exceeds the upper limit for saving files, removed: ",
			info.absFilePath)
		_ = os.Remove(info.absFilePath)
		return
	}
	logger.Infof("FTPLog %s: FTP File recorder is uploading", info.ftpLog.ID)

	for i := 0; i <= maxRetry; i++ {
		logger.Infof("Upload FTP file: %s, type: %s", info.absFilePath, r.storage.TypeName())
		err := r.storage.Upload(info.absFilePath, info.Target)
		if err == nil {
			_ = os.Remove(info.absFilePath)
			if err := r.jmsService.FinishFTPFile(info.ftpLog.ID); err != nil {
				logger.Errorf("FTP file %s upload failed: %s", info.ftpLog.ID, err)
			}
			break
		}
		logger.Errorf("Upload FTP file err: %s", err)
		// 如果还是失败，上传 server 再传一次
		if i == maxRetry {
			if r.storage.TypeName() == "server" {
				break
			}
			logger.Errorf("Session[%s] using server storage retry upload", info.ftpLog.ID)
			r.storage = storage.FTPServerStorage{StorageType: "server", JmsService: r.jmsService}
			r.UploadFile(3, info.ftpLog.ID)
			break
		}
	}
}

type FTPFileInfo struct {
	ftpLog *model.FTPLog
	fd     *os.File

	absFilePath string
	Target      string

	maxWrittenSize int64
	writtenBytes   int64
	discarded      bool
}

func (f *FTPFileInfo) WriteFromReader(r io.Reader) error {
	buf := make([]byte, 32*1024)
	var err error
	for {
		nr, er := r.Read(buf)
		if nr > 0 {
			nw, ew := f.fd.Write(buf[0:nr])
			if nw > 0 {
				f.writtenBytes += int64(nw)
				if f.isExceedWrittenSize() {
					logger.Errorf("FTP file %s is exceeds the max limit and discard it",
						f.ftpLog.ID)
					return nil
				}
			}
			if ew != nil {
				err = ew
				break
			}
			if nr != nw {
				err = io.ErrShortWrite
				break
			}
		}
		if er != nil {
			if er != io.EOF {
				err = er
			}
			break
		}
	}
	return err
}

func (f *FTPFileInfo) isExceedWrittenSize() bool {
	return f.writtenBytes >= f.maxWrittenSize
}

func (f *FTPFileInfo) Close() error {
	if f.fd != nil {
		err := f.fd.Close()
		f.fd = nil
		return err
	}
	return nil
}

func GetFTPFileRecorder(jmsService *service.JMService) *FTPFileRecorder {
	terminalConfig, _ := jmsService.GetTerminalConfig()
	maxSize := int64(terminalConfig.MaxStoreFTPFileSize) * 1024 * 1024
	recorder := NewFTPFileRecord(jmsService, NewFTPFileStorage(jmsService, &terminalConfig), maxSize)
	return recorder
}
