package dtmsvr

import (
	"context"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/client/dtmcli/dtmimp"
	"github.com/dtm-labs/logger"
)

type transTccProcessor struct {
	*TransGlobal
}

func init() {
	registorProcessorCreator("tcc", func(trans *TransGlobal) transProcessor { return &transTccProcessor{TransGlobal: trans} })
}

func (t *transTccProcessor) GenBranches() []TransBranch {
	return []TransBranch{}
}

func (t *transTccProcessor) ProcessOnce(ctx context.Context, branches []TransBranch) error {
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
			logger.Debugf("tcc cron abandon this round: %s, moved: %t, err: %v", fresh.Gid, moved, err)
			return nil
		}
	}
	op := dtmimp.If(t.Status == dtmcli.StatusSubmitted, dtmimp.OpConfirm, dtmimp.OpCancel).(string)
	for current := len(branches) - 1; current >= 0; current-- {
		if branches[current].Op == op && branches[current].Status == dtmcli.StatusPrepared {
			logger.Debugf("branch info: current: %d ID: %d", current, branches[current].ID)
			err := t.execBranch(ctx, &branches[current], current)
			if err != nil {
				return err
			}
		}
	}
	target := dtmimp.If(t.Status == dtmcli.StatusSubmitted, dtmcli.StatusSucceed, dtmcli.StatusFailed).(string)
	fresh, moved, err := t.changeStatusWithAdjudication(target)
	if err != nil || !moved {
		logger.Debugf("tcc cron abandon terminal status: %s, moved: %t, err: %v", fresh.Gid, moved, err)
		return nil
	}
	return nil
}
