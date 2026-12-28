package sandbox

import (
	"context"
	"net/http"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LivePods maps physical UIDs to the IDs used by the dispatch page.
// A nil reading means the whole inventory is unavailable.
type LivePods struct {
	ObservedAt time.Time         `json:"observed_at"`
	ByUID      map[string]string `json:"by_uid"`
}

func (k *KubeService) LivePods(ctx context.Context) *LivePods {
	live := &LivePods{ObservedAt: time.Now().UTC(), ByUID: map[string]string{}}
	list, err := k.cfg.Client.CoreV1().Pods(k.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: k.selector()})
	if err != nil {
		return nil
	}
	for i := range list.Items {
		p := &list.Items[i]
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		uid := string(p.UID)
		if uid == "" || p.Name == "" || live.ByUID[uid] != "" {
			return nil
		}
		live.ByUID[uid] = p.Name
	}
	return live
}

func (r *RemoteService) LivePods(ctx context.Context) *LivePods {
	return r.livePods(ctx, r.Pod)
}
func (r *RemoteService) livePods(ctx context.Context, lookup func(PodID) (PodInfo, bool)) *LivePods {
	var response struct {
		ObservedAt time.Time `json:"observedAt"`
		Pods       []struct {
			ID         string `json:"sandboxId"`
			Generation int    `json:"generation"`
			UID        string `json:"uid"`
		} `json:"pods"`
	}
	code, err := r.call(ctx, http.MethodGet, "/live-pods", nil, nil, &response)
	if err != nil || code != http.StatusOK || response.Pods == nil {
		return nil
	}
	live := &LivePods{ObservedAt: response.ObservedAt, ByUID: map[string]string{}}
	var scope map[string]remoteSandbox
	seenID, seenUID := map[string]bool{}, map[string]bool{}
	for _, p := range response.Pods {
		if strings.TrimSpace(p.UID) == "" || strings.TrimSpace(p.ID) == "" || p.Generation < 1 || seenID[p.ID] || seenUID[p.UID] {
			return nil
		}
		seenID[p.ID], seenUID[p.UID] = true, true
		pd, ok := lookup(PodID(p.ID))
		if !ok {
			// The lifecycle key can serve other manager instances. An unknown
			// sandbox in our own list means adoption has not caught up yet.
			if scope == nil {
				scope, err = r.list(ctx)
				if err != nil {
					return nil
				}
			}
			if _, ours := scope[p.ID]; ours {
				return nil
			}
			continue
		}
		if pd.Generation != p.Generation {
			return nil
		}
		live.ByUID[p.UID] = p.ID
	}
	if age := time.Since(live.ObservedAt); age > 10*time.Second || age < -time.Second {
		return nil
	}
	return live
}
