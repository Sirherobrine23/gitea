// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package public

import (
	"context"
	"io"
	"net/http"
	"os"
	"time"

	"gitea.dev/modules/log"
	"gitea.dev/modules/setting"
)

const serviceWorkerSourcePath = "web_src/js/notifications-serviceworker.ts"

// ServiceWorkerHandlerFunc serves the notifications Service Worker with a root scope header and no-cache policy.
func ServiceWorkerHandlerFunc() http.HandlerFunc {
	assetFS := AssetFS()
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Service-Worker-Allowed", setting.AppSubURL+"/")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Content-Type", "application/javascript; charset=utf-8")

		if IsViteDevMode() {
			devURL := getViteDevServerBaseURL() + "/" + serviceWorkerSourcePath
			ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
			defer cancel()
			proxyReq, err := http.NewRequestWithContext(ctx, http.MethodGet, devURL, nil)
			if err != nil {
				http.Error(w, "service worker request failed", http.StatusBadGateway)
				return
			}
			resp, err := http.DefaultClient.Do(proxyReq)
			if err != nil {
				log.Error("ServiceWorkerHandlerFunc: fetch dev service worker failed: %v", err)
				http.Error(w, "service worker unavailable", http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				w.WriteHeader(resp.StatusCode)
				return
			}
			if req.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(w, resp.Body)
			return
		}

		entry := getManifestData().entries[serviceWorkerSourcePath]
		if entry == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f, err := http.FS(assetFS).Open("assets/" + entry.File)
		if err != nil {
			if os.IsNotExist(err) {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			log.Error("ServiceWorkerHandlerFunc: open %q failed: %v", entry.File, err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			log.Error("ServiceWorkerHandlerFunc: stat %q failed: %v", entry.File, err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		http.ServeContent(w, req, "service-worker.js", fi.ModTime(), f)
	}
}
