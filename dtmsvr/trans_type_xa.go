package dtmsvr

import (
	"context"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/client/dtmcli/dtmimp"
	"github.com/dtm-labs/logger"
)

type transXaProcessor struct {
	*TransGlobal
}

func init() {
	registorProcessorCreator("xa", func(trans *TransGlobal) transProcessor { return &transXaProcessor{TransGlobal: trans} })
}

func (t *transXaProcessor) GenBranches() []TransBranch {
	return []TransBranch{}
}

func (t *transXaProcessor) ProcessOnce(ctx context.Context, branches []TransBranch) error {
	if !t.needProcess() {
		return nil
	}
	if t.Status == dtmcli.StatusPrepared && t.isTimeout() {
		fresh, moved, err := t.changeStatusWithAdjudication(
			dtmcli.StatusAborting, withRollbackReason(t.timeoutRollbackReason()))
		if err != nil || !moved {
			// lost the compare-and-swap (e.g. submit moved it to submitted, or
			// another cron round already moved it): abandon this round without
			// touching storage through the stale receiver object.
			logger.Debugf("xa cron abandon this round: %s, moved: %t, err: %v", fresh.Gid, moved, err)
			return nil
		}
	}
	currentType := dtmimp.If(t.Status == dtmcli.StatusSubmitted, dtmimp.OpCommit, dtmimp.OpRollback).(string)
	for i, branch := range branches {
		if branch.Op == currentType && branch.Status != dtmcli.StatusSucceed {
			err := t.execBranch(ctx, &branch, i)
			if err != nil {
				return err
			}
		}
	}
	target := dtmimp.If(t.Status == dtmcli.StatusSubmitted, dtmcli.StatusSucceed, dtmcli.StatusFailed).(string)
	fresh, moved, err := t.changeStatusWithAdjudication(target)
	if err != nil || !moved {
		logger.Debugf("xa cron abandon terminal status: %s, moved: %t, err: %v", fresh.Gid, moved, err)
		return nil
	}
	return nil
}
