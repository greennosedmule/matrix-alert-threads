# Kubernetes example

Placeholder names throughout: replace the image, the namespaces, the pod
labels in the NetworkPolicy and the values in `config.yaml`.

1. Create the Secret with the two tokens (never commit them):

   ```
   kubectl -n alerts create secret generic matrix-alert-threads \
     --from-file=webhook-token=./webhook-token \
     --from-file=matrix-token=./matrix-token
   ```

2. `kubectl apply -f .`

One replica only: the state is a SQLite file on a ReadWriteOnce volume, and
the Deployment uses `Recreate` so two pods never open it at once.
