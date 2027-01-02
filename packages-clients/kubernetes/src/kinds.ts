/** The kinds of Kubernetes' objects, and how one is named. */
import { type V1ObjectMeta } from "@alasio/kubernetes-generated";
import { type Schema } from "effect";

/** An object, as far as every one is alike. */
export interface KubernetesObject {
  readonly apiVersion?: string;
  readonly kind?: string;
  readonly metadata?: V1ObjectMeta;
}

/** A kind of object: where the API has its objects, and the Schema of one. */
export interface Kind<T extends KubernetesObject> {
  readonly apiVersion: string;
  readonly kind: string;
  readonly plural: string;
  /** Whether its objects are in a namespace each, or in none. */
  readonly namespaced: boolean;
  readonly schema: Schema.Decoder<T>;
}

/** An object of some kind, by its name and, where its kind has them, its namespace. */
export interface ObjectName {
  readonly namespace?: string | undefined;
  readonly name: string;
}

/** Which objects of a kind: of every namespace where none is given, and all of them where nothing selects. */
export interface Selection {
  readonly namespace?: string | undefined;
  readonly labelSelector?: string | undefined;
  readonly fieldSelector?: string | undefined;
}

/** Where the API has the objects of `kind`: in `namespace`, or in all of them. */
export const pathOf = (
  { apiVersion, plural, namespaced }: Omit<Kind<KubernetesObject>, "schema">,
  namespace?: string,
): string => {
  const group = apiVersion.includes("/")
    ? `/apis/${apiVersion}`
    : `/api/${apiVersion}`;
  return namespaced && namespace !== undefined && namespace !== ""
    ? `${group}/namespaces/${encodeURIComponent(namespace)}/${plural}`
    : `${group}/${plural}`;
};

/** Where the API has one object of `kind`. */
export const pathOfObject = (
  kind: Omit<Kind<KubernetesObject>, "schema">,
  { namespace, name }: ObjectName,
): string => `${pathOf(kind, namespace)}/${encodeURIComponent(name)}`;

export { KINDS } from "@alasio/kubernetes-generated";
