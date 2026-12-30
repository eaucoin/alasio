/**
 * Neon's image declares its working directory, /data, a volume, and leaves in it an archive of
 * every Postgres it is built with, about 600 MB, which nothing runs. containerd copies what an
 * image has at a volume it declares into a directory of each container made of it, unless the
 * container mounts something there: so every container of Neon's image that keeps nothing of its
 * own there mounts an empty directory instead, and none starts by writing 600 MB, nor holds them
 * for as long as it is kept, ended or not.
 */
import type { KubernetesObject, V1Container, V1PodSpec } from "@kubernetes/client-node";

import { imageReference } from "../images.ts";
import type { InstallConfig } from "./config.ts";

/** The volume Neon's image declares. */
const NEON_IMAGE_VOLUME = "/data";
/** The empty directory mounted there. */
const EMPTY = "image-data";

/** `pod`, its containers of `image` that mount nothing at the volume it declares given an empty directory there. */
function emptied(pod: V1PodSpec, image: string): V1PodSpec {
  const copies = (container: V1Container) => container.image === image && !container.volumeMounts?.some(({ mountPath }) => mountPath === NEON_IMAGE_VOLUME);
  if (![...(pod.initContainers ?? []), ...pod.containers].some(copies)) return pod;
  // Before what it mounts inside it, as the pageserver its volume.
  const mounted = (container: V1Container): V1Container =>
    copies(container) ? { ...container, volumeMounts: [{ name: EMPTY, mountPath: NEON_IMAGE_VOLUME }, ...(container.volumeMounts ?? [])] } : container;
  return {
    ...pod,
    ...(pod.initContainers ? { initContainers: pod.initContainers.map(mounted) } : {}),
    containers: pod.containers.map(mounted),
    volumes: [...(pod.volumes ?? []), { name: EMPTY, emptyDir: {} }],
  };
}

/** A workload, wherever its kind keeps its pods' spec. */
type Workload = KubernetesObject & { spec?: { template?: { spec?: V1PodSpec }; jobTemplate?: { spec?: { template?: { spec?: V1PodSpec } } } } };

/** `objects`, no container of Neon's image among them given a copy of what the image has at the volume it declares, as the module says. */
export function withoutImageCopies(config: InstallConfig, objects: readonly KubernetesObject[]): KubernetesObject[] {
  const image = imageReference(config.neon.image);
  return objects.map((object) => {
    const { spec } = object as Workload;
    if (spec?.template?.spec?.containers) return { ...object, spec: { ...spec, template: { ...spec.template, spec: emptied(spec.template.spec, image) } } };
    const job = spec?.jobTemplate?.spec;
    if (!job?.template?.spec) return object;
    return { ...object, spec: { ...spec, jobTemplate: { ...spec?.jobTemplate, spec: { ...job, template: { ...job.template, spec: emptied(job.template.spec, image) } } } } };
  });
}
