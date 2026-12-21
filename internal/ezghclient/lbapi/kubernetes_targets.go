package lbapi

import (
	"context"
	"fmt"
	"net/http"

	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/apiclient"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/ids"
)

// SandboxTarget identifies one immutable placement attempt. lb-api verifies the
// active regional lease and cluster Bot before accepting its Pod IP.
type SandboxTarget struct {
	SandboxID string `json:"sandboxId"`
	PodUID    string `json:"podUid"`
	Attempt   int64  `json:"attempt"`
}

// KubernetesTarget keeps the lease identity on registration and list responses.
// Ordinary targets and pre-Sandbox lb-api versions leave it nil.
type KubernetesTarget struct {
	Target
	Sandbox *SandboxTarget `json:"sandbox"`
}

func (c *Client) ListKubernetesTargets(ctx context.Context, orgID, projectID, group string, limit int, cursor string) (apiclient.Page[KubernetesTarget], error) {
	var out struct {
		Targets    []KubernetesTarget `json:"targets"`
		NextCursor *string            `json:"nextCursor"`
	}
	err := c.do(ctx, http.MethodGet, groupPath(orgID, projectID, group)+"/targets", pageQuery(limit, cursor), nil, &out)
	return apiclient.Page[KubernetesTarget]{Items: out.Targets, NextCursor: out.NextCursor}, err
}

func (c *Client) RegisterKubernetesTarget(ctx context.Context, orgID, projectID, group, address string, port int, sandbox *SandboxTarget) (*KubernetesTarget, error) {
	body := struct {
		PrivateIPv4 string         `json:"privateIpv4"`
		Port        int            `json:"port"`
		Sandbox     *SandboxTarget `json:"sandbox,omitempty"`
	}{address, port, sandbox}
	req := apiclient.Request{Method: http.MethodPost, Path: groupPath(orgID, projectID, group) + "/targets", Body: body, Create: true}
	if sandbox != nil {
		// One key for this POST and its transport retries. A later re-registration
		// after a readiness drain must not replay the old target for 24 hours.
		req.IdempotencyKey = fmt.Sprintf("%s-%s-%d-%s", sandbox.SandboxID, sandbox.PodUID, sandbox.Attempt, ids.NewV7())
	}
	var out KubernetesTarget
	_, err := c.API.Do(ctx, req, &out)
	return &out, err
}
