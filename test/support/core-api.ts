/**
 * What a test asks of the API server itself beside alasio's own client, as kubelet or an operator
 * does: nodes and their status, a pod deleted or given an ephemeral container. Over node:https,
 * with the kubeconfig of the test's API server, under any runtime.
 */
import { request } from "node:https";

import { KubeConfig, type V1Node, type V1Pod } from "@kubernetes/client-node";

interface Named {
  readonly name: string;
}
interface Replaced<T> extends Named {
  readonly body: T;
}

const inBase64 = (data: string | undefined) => (data === undefined ? undefined : Buffer.from(data, "base64"));

/** The API server KUBECONFIG names, or the kubeconfig `file`, asked as its user, by a token or a certificate. */
export function coreApi(file?: string) {
  const config = new KubeConfig();
  if (file === undefined) config.loadFromDefault();
  else config.loadFromFile(file);
  const cluster = config.getCurrentCluster();
  const user = config.getCurrentUser();
  const ask = <T>(method: string, path: string, body?: object, type = "application/json"): Promise<T> =>
    new Promise((resolve, reject) => {
      const asked = request(`${cluster?.server}/api/v1${path}`, {
        method,
        ca: inBase64(cluster?.caData),
        cert: inBase64(user?.certData),
        key: inBase64(user?.keyData),
        headers: { "content-type": type, ...(user?.token ? { authorization: `Bearer ${user.token}` } : {}) },
      }, (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () => {
          const answer = JSON.parse(Buffer.concat(chunks).toString()) as T & { readonly message?: string };
          if ((response.statusCode ?? 500) < 300) resolve(answer);
          else reject(Object.assign(new Error(answer.message), { code: response.statusCode }));
        });
      });
      asked.on("error", reject);
      asked.end(body === undefined ? undefined : JSON.stringify(body));
    });
  return {
    /** A pod given to a node, as the scheduler gives it. */
    bindNamespacedPod: ({ name, namespace, node }: Named & { readonly namespace: string; readonly node: string }) =>
      ask<object>("POST", `/namespaces/${namespace}/pods/${name}/binding`, { apiVersion: "v1", kind: "Binding", metadata: { name, namespace }, target: { apiVersion: "v1", kind: "Node", name: node } }),
    createNode: ({ body }: { readonly body: V1Node }) => ask<V1Node>("POST", "/nodes", body),
    readNode: ({ name }: Named) => ask<V1Node>("GET", `/nodes/${name}`),
    replaceNode: ({ name, body }: Replaced<V1Node>) => ask<V1Node>("PUT", `/nodes/${name}`, body),
    replaceNodeStatus: ({ name, body }: Replaced<V1Node>) => ask<V1Node>("PUT", `/nodes/${name}/status`, body),
    deleteNamespacedPod: ({ name, namespace, gracePeriodSeconds }: Named & { readonly namespace: string; readonly gracePeriodSeconds: number }) =>
      ask<V1Pod>("DELETE", `/namespaces/${namespace}/pods/${name}?gracePeriodSeconds=${gracePeriodSeconds}`),
    /** Merges `status` into the pod's as kubelet's patches are, its conditions by their type. */
    patchNamespacedPodStatus: ({ name, namespace, status }: Named & { readonly namespace: string; readonly status: object }) =>
      ask<V1Pod>("PATCH", `/namespaces/${namespace}/pods/${name}/status?fieldManager=alasio-e2e`, { status }, "application/strategic-merge-patch+json"),
    replaceNamespacedPodEphemeralcontainers: ({ name, namespace, body }: Replaced<V1Pod> & { readonly namespace: string }) =>
      ask<V1Pod>("PUT", `/namespaces/${namespace}/pods/${name}/ephemeralcontainers`, body),
  };
}
