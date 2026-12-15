.PHONY: test lint gameday status clean-sandbox

test:
	python -m pytest -v services/incident-correlator/tests/ services/gitops-remediator/tests/

lint:
	helm lint charts/kubepulse
	kubeconform -strict -kubernetes-version 1.33.0 -summary apps/sandbox-apps/ platform/schema-registry/ services/k8s-event-watcher/k8s/ services/alertmanager-bridge/k8s/
	helm template kubepulse charts/kubepulse | kubeconform -strict -kubernetes-version 1.33.0 -ignore-missing-schemas -summary

gameday:
	MSYS_NO_PATHCONV=1 python gameday/run_gameday.py

status:
	MSYS_NO_PATHCONV=1 kubectl get applications -n argocd
	MSYS_NO_PATHCONV=1 kubectl get pods -n kafka
	MSYS_NO_PATHCONV=1 kubectl get pods -n monitoring
	MSYS_NO_PATHCONV=1 kubectl get pods -n sandbox-apps

clean-sandbox:
	MSYS_NO_PATHCONV=1 kubectl rollout restart deployment/leaky-worker deployment/flaky-api -n sandbox-apps

