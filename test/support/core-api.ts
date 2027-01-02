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

/** The API server KUBECONFIG names. */
export function coreApi() {
  const config = new KubeConfig();
  config.loadFromDefault();
  const cluster = config.getCurrentCluster();
  const token = config.getCurrentUser()?.token;
  const ask = <T>(method: string, path: string, body?: object): Promise<T> =>
    new Promise((resolve, reject) => {
      const asked = request(`${cluster?.server}/api/v1${path}`, { method, ca: Buffer.from(cluster?.caData ?? "", "base64"), headers: { authorization: `Bearer ${token}`, "content-type": "application/json" } }, (response) => {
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
    replaceNamespacedPodEphemeralcontainers: ({ name, namespace, body }: Replaced<V1Pod> & { readonly namespace: string }) =>
      ask<V1Pod>("PUT", `/namespaces/${namespace}/pods/${name}/ephemeralcontainers`, body),
  };
}
