package sandbox

import (
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

// UsageUnit is what a WorkspaceUsageLimit's Current and Max are measured in.
type UsageUnit string

const (
	UsageUnitCount       UsageUnit = "count"
	UsageUnitBytes       UsageUnit = "bytes"
	UsageUnitUnspecified UsageUnit = "unspecified"
)

// WorkspaceUsageLimit is one usage dimension for a workspace with its current usage and effective limit.
type WorkspaceUsageLimit struct {
	// Key is stable: "max_concurrent_vcpus", "max_concurrent_memory", "max_concurrent_jobs", "storage".
	Key   string
	Label string
	Unit  UsageUnit
	// Current counts resources holding live VMs; paused sessions are excluded.
	Current int64
	// Max is the effective limit, or nil when unlimited or not set.
	Max      *int64
	HelpText string
}

func workspaceUsageLimitFromProto(limit *sandboxv1.WorkspaceSandboxUsageLimit) WorkspaceUsageLimit {
	return WorkspaceUsageLimit{
		Key:      limit.GetKey(),
		Label:    limit.GetLabel(),
		Unit:     usageUnitFromProto(limit.GetUnit()),
		Current:  limit.GetCurrent(),
		Max:      limit.Max,
		HelpText: limit.GetHelpText(),
	}
}

func usageUnitFromProto(unit sandboxv1.SandboxUsageUnit) UsageUnit {
	switch unit {
	case sandboxv1.SandboxUsageUnit_SANDBOX_USAGE_UNIT_COUNT:
		return UsageUnitCount
	case sandboxv1.SandboxUsageUnit_SANDBOX_USAGE_UNIT_BYTES:
		return UsageUnitBytes
	default:
		return UsageUnitUnspecified
	}
}
