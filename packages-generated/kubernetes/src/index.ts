/**
 * The objects of Kubernetes' API, of version 1.37, as it describes them: what alasio makes and
 * reads of it. Written by bun run generate from description.json, and not by hand.
 */
import { Schema } from "effect";

export const V1AuditAnnotation = Schema.Struct({
  key: Schema.String,
  valueExpression: Schema.String,
});
export interface V1AuditAnnotation extends Schema.Schema.Type<typeof V1AuditAnnotation> {}

export const V1ExpressionWarning = Schema.Struct({
  fieldRef: Schema.String,
  warning: Schema.String,
});
export interface V1ExpressionWarning extends Schema.Schema.Type<typeof V1ExpressionWarning> {}

export const V1MatchCondition = Schema.Struct({
  expression: Schema.String,
  name: Schema.String,
});
export interface V1MatchCondition extends Schema.Schema.Type<typeof V1MatchCondition> {}

export const V1NamedRuleWithOperations = Schema.Struct({
  apiGroups: Schema.optionalKey(Schema.Array(Schema.String)),
  apiVersions: Schema.optionalKey(Schema.Array(Schema.String)),
  operations: Schema.optionalKey(Schema.Array(Schema.String)),
  resourceNames: Schema.optionalKey(Schema.Array(Schema.String)),
  resources: Schema.optionalKey(Schema.Array(Schema.String)),
  scope: Schema.optionalKey(Schema.String),
});
export interface V1NamedRuleWithOperations extends Schema.Schema.Type<typeof V1NamedRuleWithOperations> {}

export const V1LabelSelectorRequirement = Schema.Struct({
  key: Schema.String,
  operator: Schema.String,
  values: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1LabelSelectorRequirement extends Schema.Schema.Type<typeof V1LabelSelectorRequirement> {}

export const V1LabelSelector = Schema.Struct({
  matchExpressions: Schema.optionalKey(Schema.Array(V1LabelSelectorRequirement)),
  matchLabels: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
});
export interface V1LabelSelector extends Schema.Schema.Type<typeof V1LabelSelector> {}

export const V1MatchResources = Schema.Struct({
  excludeResourceRules: Schema.optionalKey(Schema.Array(V1NamedRuleWithOperations)),
  matchPolicy: Schema.optionalKey(Schema.String),
  namespaceSelector: Schema.optionalKey(V1LabelSelector),
  objectSelector: Schema.optionalKey(V1LabelSelector),
  resourceRules: Schema.optionalKey(Schema.Array(V1NamedRuleWithOperations)),
});
export interface V1MatchResources extends Schema.Schema.Type<typeof V1MatchResources> {}

export const AdmissionregistrationV1ServiceReference = Schema.Struct({
  name: Schema.String,
  namespace: Schema.String,
  path: Schema.optionalKey(Schema.String),
  port: Schema.optionalKey(Schema.Number),
});
export interface AdmissionregistrationV1ServiceReference extends Schema.Schema.Type<typeof AdmissionregistrationV1ServiceReference> {}

export const AdmissionregistrationV1WebhookClientConfig = Schema.Struct({
  caBundle: Schema.optionalKey(Schema.String),
  service: Schema.optionalKey(AdmissionregistrationV1ServiceReference),
  url: Schema.optionalKey(Schema.String),
});
export interface AdmissionregistrationV1WebhookClientConfig extends Schema.Schema.Type<typeof AdmissionregistrationV1WebhookClientConfig> {}

export const V1RuleWithOperations = Schema.Struct({
  apiGroups: Schema.optionalKey(Schema.Array(Schema.String)),
  apiVersions: Schema.optionalKey(Schema.Array(Schema.String)),
  operations: Schema.optionalKey(Schema.Array(Schema.String)),
  resources: Schema.optionalKey(Schema.Array(Schema.String)),
  scope: Schema.optionalKey(Schema.String),
});
export interface V1RuleWithOperations extends Schema.Schema.Type<typeof V1RuleWithOperations> {}

export const V1MutatingWebhook = Schema.Struct({
  admissionReviewVersions: Schema.Array(Schema.String),
  clientConfig: AdmissionregistrationV1WebhookClientConfig,
  failurePolicy: Schema.optionalKey(Schema.String),
  matchConditions: Schema.optionalKey(Schema.Array(V1MatchCondition)),
  matchPolicy: Schema.optionalKey(Schema.String),
  name: Schema.String,
  namespaceSelector: Schema.optionalKey(V1LabelSelector),
  objectSelector: Schema.optionalKey(V1LabelSelector),
  reinvocationPolicy: Schema.optionalKey(Schema.String),
  rules: Schema.optionalKey(Schema.Array(V1RuleWithOperations)),
  sideEffects: Schema.String,
  timeoutSeconds: Schema.optionalKey(Schema.Number),
});
export interface V1MutatingWebhook extends Schema.Schema.Type<typeof V1MutatingWebhook> {}

export const V1Time = Schema.String;
export type V1Time = typeof V1Time.Type;

export const V1FieldsV1 = Schema.Record(Schema.String, Schema.Json);
export type V1FieldsV1 = typeof V1FieldsV1.Type;

export const V1ManagedFieldsEntry = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  fieldsType: Schema.optionalKey(Schema.String),
  fieldsV1: Schema.optionalKey(V1FieldsV1),
  manager: Schema.optionalKey(Schema.String),
  operation: Schema.optionalKey(Schema.String),
  subresource: Schema.optionalKey(Schema.String),
  time: Schema.optionalKey(V1Time),
});
export interface V1ManagedFieldsEntry extends Schema.Schema.Type<typeof V1ManagedFieldsEntry> {}

export const V1OwnerReference = Schema.Struct({
  apiVersion: Schema.String,
  blockOwnerDeletion: Schema.optionalKey(Schema.Boolean),
  controller: Schema.optionalKey(Schema.Boolean),
  kind: Schema.String,
  name: Schema.String,
  uid: Schema.String,
});
export interface V1OwnerReference extends Schema.Schema.Type<typeof V1OwnerReference> {}

export const V1ObjectMeta = Schema.Struct({
  annotations: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  creationTimestamp: Schema.optionalKey(V1Time),
  deletionGracePeriodSeconds: Schema.optionalKey(Schema.Number),
  deletionTimestamp: Schema.optionalKey(V1Time),
  finalizers: Schema.optionalKey(Schema.Array(Schema.String)),
  generateName: Schema.optionalKey(Schema.String),
  generation: Schema.optionalKey(Schema.Number),
  labels: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  managedFields: Schema.optionalKey(Schema.Array(V1ManagedFieldsEntry)),
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  ownerReferences: Schema.optionalKey(Schema.Array(V1OwnerReference)),
  resourceVersion: Schema.optionalKey(Schema.String),
  selfLink: Schema.optionalKey(Schema.String),
  uid: Schema.optionalKey(Schema.String),
});
export interface V1ObjectMeta extends Schema.Schema.Type<typeof V1ObjectMeta> {}

export const V1MutatingWebhookConfiguration = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("admissionregistration.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("MutatingWebhookConfiguration")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  webhooks: Schema.optionalKey(Schema.Array(V1MutatingWebhook)),
});
export interface V1MutatingWebhookConfiguration extends Schema.Schema.Type<typeof V1MutatingWebhookConfiguration> {}

export const V1ParamKind = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  kind: Schema.optionalKey(Schema.String),
});
export interface V1ParamKind extends Schema.Schema.Type<typeof V1ParamKind> {}

export const V1ParamRef = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  parameterNotFoundAction: Schema.optionalKey(Schema.String),
  selector: Schema.optionalKey(V1LabelSelector),
});
export interface V1ParamRef extends Schema.Schema.Type<typeof V1ParamRef> {}

export const V1TypeChecking = Schema.Struct({
  expressionWarnings: Schema.optionalKey(Schema.Array(V1ExpressionWarning)),
});
export interface V1TypeChecking extends Schema.Schema.Type<typeof V1TypeChecking> {}

export const V1Validation = Schema.Struct({
  expression: Schema.String,
  message: Schema.optionalKey(Schema.String),
  messageExpression: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
});
export interface V1Validation extends Schema.Schema.Type<typeof V1Validation> {}

export const V1Variable = Schema.Struct({
  expression: Schema.String,
  name: Schema.String,
});
export interface V1Variable extends Schema.Schema.Type<typeof V1Variable> {}

export const V1ValidatingAdmissionPolicySpec = Schema.Struct({
  auditAnnotations: Schema.optionalKey(Schema.Array(V1AuditAnnotation)),
  failurePolicy: Schema.optionalKey(Schema.String),
  matchConditions: Schema.optionalKey(Schema.Array(V1MatchCondition)),
  matchConstraints: Schema.optionalKey(V1MatchResources),
  paramKind: Schema.optionalKey(V1ParamKind),
  validations: Schema.optionalKey(Schema.Array(V1Validation)),
  variables: Schema.optionalKey(Schema.Array(V1Variable)),
});
export interface V1ValidatingAdmissionPolicySpec extends Schema.Schema.Type<typeof V1ValidatingAdmissionPolicySpec> {}

export const V1Condition = Schema.Struct({
  lastTransitionTime: V1Time,
  message: Schema.String,
  observedGeneration: Schema.optionalKey(Schema.Number),
  reason: Schema.String,
  status: Schema.String,
  type: Schema.String,
});
export interface V1Condition extends Schema.Schema.Type<typeof V1Condition> {}

export const V1ValidatingAdmissionPolicyStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V1Condition)),
  observedGeneration: Schema.optionalKey(Schema.Number),
  typeChecking: Schema.optionalKey(V1TypeChecking),
});
export interface V1ValidatingAdmissionPolicyStatus extends Schema.Schema.Type<typeof V1ValidatingAdmissionPolicyStatus> {}

export const V1ValidatingAdmissionPolicy = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("admissionregistration.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("ValidatingAdmissionPolicy")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1ValidatingAdmissionPolicySpec),
  status: Schema.optionalKey(V1ValidatingAdmissionPolicyStatus),
});
export interface V1ValidatingAdmissionPolicy extends Schema.Schema.Type<typeof V1ValidatingAdmissionPolicy> {}

export const V1ValidatingAdmissionPolicyBindingSpec = Schema.Struct({
  matchResources: Schema.optionalKey(V1MatchResources),
  paramRef: Schema.optionalKey(V1ParamRef),
  policyName: Schema.String,
  validationActions: Schema.Array(Schema.String),
});
export interface V1ValidatingAdmissionPolicyBindingSpec extends Schema.Schema.Type<typeof V1ValidatingAdmissionPolicyBindingSpec> {}

export const V1ValidatingAdmissionPolicyBinding = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("admissionregistration.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("ValidatingAdmissionPolicyBinding")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1ValidatingAdmissionPolicyBindingSpec,
});
export interface V1ValidatingAdmissionPolicyBinding extends Schema.Schema.Type<typeof V1ValidatingAdmissionPolicyBinding> {}

export const V1ValidatingWebhook = Schema.Struct({
  admissionReviewVersions: Schema.Array(Schema.String),
  clientConfig: AdmissionregistrationV1WebhookClientConfig,
  failurePolicy: Schema.optionalKey(Schema.String),
  matchConditions: Schema.optionalKey(Schema.Array(V1MatchCondition)),
  matchPolicy: Schema.optionalKey(Schema.String),
  name: Schema.String,
  namespaceSelector: Schema.optionalKey(V1LabelSelector),
  objectSelector: Schema.optionalKey(V1LabelSelector),
  rules: Schema.optionalKey(Schema.Array(V1RuleWithOperations)),
  sideEffects: Schema.String,
  timeoutSeconds: Schema.optionalKey(Schema.Number),
});
export interface V1ValidatingWebhook extends Schema.Schema.Type<typeof V1ValidatingWebhook> {}

export const V1ValidatingWebhookConfiguration = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("admissionregistration.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("ValidatingWebhookConfiguration")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  webhooks: Schema.optionalKey(Schema.Array(V1ValidatingWebhook)),
});
export interface V1ValidatingWebhookConfiguration extends Schema.Schema.Type<typeof V1ValidatingWebhookConfiguration> {}

export const RawExtension = Schema.Record(Schema.String, Schema.Json);
export type RawExtension = typeof RawExtension.Type;

export const V1ControllerRevision = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apps/v1")),
  data: RawExtension,
  kind: Schema.optionalKey(Schema.Literal("ControllerRevision")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  revision: Schema.optionalKey(Schema.Number),
});
export interface V1ControllerRevision extends Schema.Schema.Type<typeof V1ControllerRevision> {}

export const V1NodeSelectorRequirement = Schema.Struct({
  key: Schema.String,
  operator: Schema.String,
  values: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1NodeSelectorRequirement extends Schema.Schema.Type<typeof V1NodeSelectorRequirement> {}

export const V1NodeSelectorTerm = Schema.Struct({
  matchExpressions: Schema.optionalKey(Schema.Array(V1NodeSelectorRequirement)),
  matchFields: Schema.optionalKey(Schema.Array(V1NodeSelectorRequirement)),
});
export interface V1NodeSelectorTerm extends Schema.Schema.Type<typeof V1NodeSelectorTerm> {}

export const V1PreferredSchedulingTerm = Schema.Struct({
  preference: V1NodeSelectorTerm,
  weight: Schema.Number,
});
export interface V1PreferredSchedulingTerm extends Schema.Schema.Type<typeof V1PreferredSchedulingTerm> {}

export const V1NodeSelector = Schema.Struct({
  nodeSelectorTerms: Schema.Array(V1NodeSelectorTerm),
});
export interface V1NodeSelector extends Schema.Schema.Type<typeof V1NodeSelector> {}

export const V1NodeAffinity = Schema.Struct({
  preferredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(Schema.Array(V1PreferredSchedulingTerm)),
  requiredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(V1NodeSelector),
});
export interface V1NodeAffinity extends Schema.Schema.Type<typeof V1NodeAffinity> {}

export const V1PodAffinityTerm = Schema.Struct({
  labelSelector: Schema.optionalKey(V1LabelSelector),
  matchLabelKeys: Schema.optionalKey(Schema.Array(Schema.String)),
  mismatchLabelKeys: Schema.optionalKey(Schema.Array(Schema.String)),
  namespaceSelector: Schema.optionalKey(V1LabelSelector),
  namespaces: Schema.optionalKey(Schema.Array(Schema.String)),
  topologyKey: Schema.String,
});
export interface V1PodAffinityTerm extends Schema.Schema.Type<typeof V1PodAffinityTerm> {}

export const V1WeightedPodAffinityTerm = Schema.Struct({
  podAffinityTerm: V1PodAffinityTerm,
  weight: Schema.Number,
});
export interface V1WeightedPodAffinityTerm extends Schema.Schema.Type<typeof V1WeightedPodAffinityTerm> {}

export const V1PodAffinity = Schema.Struct({
  preferredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(Schema.Array(V1WeightedPodAffinityTerm)),
  requiredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(Schema.Array(V1PodAffinityTerm)),
});
export interface V1PodAffinity extends Schema.Schema.Type<typeof V1PodAffinity> {}

export const V1PodAntiAffinity = Schema.Struct({
  preferredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(Schema.Array(V1WeightedPodAffinityTerm)),
  requiredDuringSchedulingIgnoredDuringExecution: Schema.optionalKey(Schema.Array(V1PodAffinityTerm)),
});
export interface V1PodAntiAffinity extends Schema.Schema.Type<typeof V1PodAntiAffinity> {}

export const V1Affinity = Schema.Struct({
  nodeAffinity: Schema.optionalKey(V1NodeAffinity),
  podAffinity: Schema.optionalKey(V1PodAffinity),
  podAntiAffinity: Schema.optionalKey(V1PodAntiAffinity),
});
export interface V1Affinity extends Schema.Schema.Type<typeof V1Affinity> {}

export const V1ConfigMapKeySelector = Schema.Struct({
  key: Schema.String,
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1ConfigMapKeySelector extends Schema.Schema.Type<typeof V1ConfigMapKeySelector> {}

export const V1ObjectFieldSelector = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  fieldPath: Schema.String,
});
export interface V1ObjectFieldSelector extends Schema.Schema.Type<typeof V1ObjectFieldSelector> {}

export const V1FileKeySelector = Schema.Struct({
  key: Schema.String,
  optional: Schema.optionalKey(Schema.Boolean),
  path: Schema.String,
  volumeName: Schema.String,
});
export interface V1FileKeySelector extends Schema.Schema.Type<typeof V1FileKeySelector> {}

export const Quantity = Schema.String;
export type Quantity = typeof Quantity.Type;

export const V1ResourceFieldSelector = Schema.Struct({
  containerName: Schema.optionalKey(Schema.String),
  divisor: Schema.optionalKey(Quantity),
  resource: Schema.String,
});
export interface V1ResourceFieldSelector extends Schema.Schema.Type<typeof V1ResourceFieldSelector> {}

export const V1SecretKeySelector = Schema.Struct({
  key: Schema.String,
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1SecretKeySelector extends Schema.Schema.Type<typeof V1SecretKeySelector> {}

export const V1EnvVarSource = Schema.Struct({
  configMapKeyRef: Schema.optionalKey(V1ConfigMapKeySelector),
  fieldRef: Schema.optionalKey(V1ObjectFieldSelector),
  fileKeyRef: Schema.optionalKey(V1FileKeySelector),
  resourceFieldRef: Schema.optionalKey(V1ResourceFieldSelector),
  secretKeyRef: Schema.optionalKey(V1SecretKeySelector),
});
export interface V1EnvVarSource extends Schema.Schema.Type<typeof V1EnvVarSource> {}

export const V1EnvVar = Schema.Struct({
  name: Schema.String,
  value: Schema.optionalKey(Schema.String),
  valueFrom: Schema.optionalKey(V1EnvVarSource),
});
export interface V1EnvVar extends Schema.Schema.Type<typeof V1EnvVar> {}

export const V1ConfigMapEnvSource = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1ConfigMapEnvSource extends Schema.Schema.Type<typeof V1ConfigMapEnvSource> {}

export const V1SecretEnvSource = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1SecretEnvSource extends Schema.Schema.Type<typeof V1SecretEnvSource> {}

export const V1EnvFromSource = Schema.Struct({
  configMapRef: Schema.optionalKey(V1ConfigMapEnvSource),
  prefix: Schema.optionalKey(Schema.String),
  secretRef: Schema.optionalKey(V1SecretEnvSource),
});
export interface V1EnvFromSource extends Schema.Schema.Type<typeof V1EnvFromSource> {}

export const V1ExecAction = Schema.Struct({
  command: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1ExecAction extends Schema.Schema.Type<typeof V1ExecAction> {}

export const V1HTTPHeader = Schema.Struct({
  name: Schema.String,
  value: Schema.String,
});
export interface V1HTTPHeader extends Schema.Schema.Type<typeof V1HTTPHeader> {}

export const IntOrString = Schema.Union([Schema.Number, Schema.String]);
export type IntOrString = typeof IntOrString.Type;

export const V1HTTPGetAction = Schema.Struct({
  host: Schema.optionalKey(Schema.String),
  httpHeaders: Schema.optionalKey(Schema.Array(V1HTTPHeader)),
  path: Schema.optionalKey(Schema.String),
  port: IntOrString,
  protocol: Schema.optionalKey(Schema.String),
  scheme: Schema.optionalKey(Schema.String),
});
export interface V1HTTPGetAction extends Schema.Schema.Type<typeof V1HTTPGetAction> {}

export const V1SleepAction = Schema.Struct({
  seconds: Schema.Number,
});
export interface V1SleepAction extends Schema.Schema.Type<typeof V1SleepAction> {}

export const V1TCPSocketAction = Schema.Struct({
  host: Schema.optionalKey(Schema.String),
  port: IntOrString,
});
export interface V1TCPSocketAction extends Schema.Schema.Type<typeof V1TCPSocketAction> {}

export const V1LifecycleHandler = Schema.Struct({
  exec: Schema.optionalKey(V1ExecAction),
  httpGet: Schema.optionalKey(V1HTTPGetAction),
  sleep: Schema.optionalKey(V1SleepAction),
  tcpSocket: Schema.optionalKey(V1TCPSocketAction),
});
export interface V1LifecycleHandler extends Schema.Schema.Type<typeof V1LifecycleHandler> {}

export const V1Lifecycle = Schema.Struct({
  postStart: Schema.optionalKey(V1LifecycleHandler),
  preStop: Schema.optionalKey(V1LifecycleHandler),
  stopSignal: Schema.optionalKey(Schema.String),
});
export interface V1Lifecycle extends Schema.Schema.Type<typeof V1Lifecycle> {}

export const V1GRPCAction = Schema.Struct({
  mode: Schema.optionalKey(Schema.String),
  port: Schema.Number,
  service: Schema.optionalKey(Schema.String),
});
export interface V1GRPCAction extends Schema.Schema.Type<typeof V1GRPCAction> {}

export const V1Probe = Schema.Struct({
  exec: Schema.optionalKey(V1ExecAction),
  failureThreshold: Schema.optionalKey(Schema.Number),
  grpc: Schema.optionalKey(V1GRPCAction),
  httpGet: Schema.optionalKey(V1HTTPGetAction),
  initialDelaySeconds: Schema.optionalKey(Schema.Number),
  periodSeconds: Schema.optionalKey(Schema.Number),
  successThreshold: Schema.optionalKey(Schema.Number),
  tcpSocket: Schema.optionalKey(V1TCPSocketAction),
  terminationGracePeriodSeconds: Schema.optionalKey(Schema.Number),
  timeoutSeconds: Schema.optionalKey(Schema.Number),
});
export interface V1Probe extends Schema.Schema.Type<typeof V1Probe> {}

export const V1ContainerPort = Schema.Struct({
  containerPort: Schema.Number,
  hostIP: Schema.optionalKey(Schema.String),
  hostPort: Schema.optionalKey(Schema.Number),
  name: Schema.optionalKey(Schema.String),
  protocol: Schema.optionalKey(Schema.String),
});
export interface V1ContainerPort extends Schema.Schema.Type<typeof V1ContainerPort> {}

export const V1ContainerResizePolicy = Schema.Struct({
  resourceName: Schema.String,
  restartPolicy: Schema.String,
});
export interface V1ContainerResizePolicy extends Schema.Schema.Type<typeof V1ContainerResizePolicy> {}

export const V1ResourceClaim = Schema.Struct({
  name: Schema.String,
  request: Schema.optionalKey(Schema.String),
});
export interface V1ResourceClaim extends Schema.Schema.Type<typeof V1ResourceClaim> {}

export const V1ResourceRequirements = Schema.Struct({
  claims: Schema.optionalKey(Schema.Array(V1ResourceClaim)),
  limits: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  requests: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
});
export interface V1ResourceRequirements extends Schema.Schema.Type<typeof V1ResourceRequirements> {}

export const V1ContainerRestartRuleOnExitCodes = Schema.Struct({
  operator: Schema.String,
  values: Schema.optionalKey(Schema.Array(Schema.Number)),
});
export interface V1ContainerRestartRuleOnExitCodes extends Schema.Schema.Type<typeof V1ContainerRestartRuleOnExitCodes> {}

export const V1ContainerRestartRule = Schema.Struct({
  action: Schema.String,
  exitCodes: Schema.optionalKey(V1ContainerRestartRuleOnExitCodes),
});
export interface V1ContainerRestartRule extends Schema.Schema.Type<typeof V1ContainerRestartRule> {}

export const V1AppArmorProfile = Schema.Struct({
  localhostProfile: Schema.optionalKey(Schema.String),
  type: Schema.String,
});
export interface V1AppArmorProfile extends Schema.Schema.Type<typeof V1AppArmorProfile> {}

export const V1Capabilities = Schema.Struct({
  add: Schema.optionalKey(Schema.Array(Schema.String)),
  drop: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1Capabilities extends Schema.Schema.Type<typeof V1Capabilities> {}

export const V1SELinuxOptions = Schema.Struct({
  level: Schema.optionalKey(Schema.String),
  role: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
  user: Schema.optionalKey(Schema.String),
});
export interface V1SELinuxOptions extends Schema.Schema.Type<typeof V1SELinuxOptions> {}

export const V1SeccompProfile = Schema.Struct({
  localhostProfile: Schema.optionalKey(Schema.String),
  type: Schema.String,
});
export interface V1SeccompProfile extends Schema.Schema.Type<typeof V1SeccompProfile> {}

export const V1WindowsSecurityContextOptions = Schema.Struct({
  gmsaCredentialSpec: Schema.optionalKey(Schema.String),
  gmsaCredentialSpecName: Schema.optionalKey(Schema.String),
  hostProcess: Schema.optionalKey(Schema.Boolean),
  runAsUserName: Schema.optionalKey(Schema.String),
});
export interface V1WindowsSecurityContextOptions extends Schema.Schema.Type<typeof V1WindowsSecurityContextOptions> {}

export const V1SecurityContext = Schema.Struct({
  allowPrivilegeEscalation: Schema.optionalKey(Schema.Boolean),
  appArmorProfile: Schema.optionalKey(V1AppArmorProfile),
  capabilities: Schema.optionalKey(V1Capabilities),
  privileged: Schema.optionalKey(Schema.Boolean),
  procMount: Schema.optionalKey(Schema.String),
  readOnlyRootFilesystem: Schema.optionalKey(Schema.Boolean),
  runAsGroup: Schema.optionalKey(Schema.Number),
  runAsNonRoot: Schema.optionalKey(Schema.Boolean),
  runAsUser: Schema.optionalKey(Schema.Number),
  seLinuxOptions: Schema.optionalKey(V1SELinuxOptions),
  seccompProfile: Schema.optionalKey(V1SeccompProfile),
  windowsOptions: Schema.optionalKey(V1WindowsSecurityContextOptions),
});
export interface V1SecurityContext extends Schema.Schema.Type<typeof V1SecurityContext> {}

export const V1VolumeDevice = Schema.Struct({
  devicePath: Schema.String,
  name: Schema.String,
});
export interface V1VolumeDevice extends Schema.Schema.Type<typeof V1VolumeDevice> {}

export const V1VolumeMount = Schema.Struct({
  bindMountOptions: Schema.optionalKey(Schema.Array(Schema.String)),
  mountPath: Schema.String,
  mountPropagation: Schema.optionalKey(Schema.String),
  name: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
  recursiveReadOnly: Schema.optionalKey(Schema.String),
  subPath: Schema.optionalKey(Schema.String),
  subPathExpr: Schema.optionalKey(Schema.String),
});
export interface V1VolumeMount extends Schema.Schema.Type<typeof V1VolumeMount> {}

export const V1Container = Schema.Struct({
  args: Schema.optionalKey(Schema.Array(Schema.String)),
  command: Schema.optionalKey(Schema.Array(Schema.String)),
  env: Schema.optionalKey(Schema.Array(V1EnvVar)),
  envFrom: Schema.optionalKey(Schema.Array(V1EnvFromSource)),
  image: Schema.optionalKey(Schema.String),
  imagePullPolicy: Schema.optionalKey(Schema.String),
  lifecycle: Schema.optionalKey(V1Lifecycle),
  livenessProbe: Schema.optionalKey(V1Probe),
  name: Schema.String,
  ports: Schema.optionalKey(Schema.Array(V1ContainerPort)),
  readinessProbe: Schema.optionalKey(V1Probe),
  resizePolicy: Schema.optionalKey(Schema.Array(V1ContainerResizePolicy)),
  resources: Schema.optionalKey(V1ResourceRequirements),
  restartPolicy: Schema.optionalKey(Schema.String),
  restartPolicyRules: Schema.optionalKey(Schema.Array(V1ContainerRestartRule)),
  securityContext: Schema.optionalKey(V1SecurityContext),
  startupProbe: Schema.optionalKey(V1Probe),
  stdin: Schema.optionalKey(Schema.Boolean),
  stdinOnce: Schema.optionalKey(Schema.Boolean),
  terminationMessagePath: Schema.optionalKey(Schema.String),
  terminationMessagePolicy: Schema.optionalKey(Schema.String),
  tty: Schema.optionalKey(Schema.Boolean),
  volumeDevices: Schema.optionalKey(Schema.Array(V1VolumeDevice)),
  volumeMounts: Schema.optionalKey(Schema.Array(V1VolumeMount)),
  workingDir: Schema.optionalKey(Schema.String),
});
export interface V1Container extends Schema.Schema.Type<typeof V1Container> {}

export const V1PodDNSConfigOption = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  value: Schema.optionalKey(Schema.String),
});
export interface V1PodDNSConfigOption extends Schema.Schema.Type<typeof V1PodDNSConfigOption> {}

export const V1PodDNSConfig = Schema.Struct({
  nameservers: Schema.optionalKey(Schema.Array(Schema.String)),
  options: Schema.optionalKey(Schema.Array(V1PodDNSConfigOption)),
  searches: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1PodDNSConfig extends Schema.Schema.Type<typeof V1PodDNSConfig> {}

export const V1EphemeralContainer = Schema.Struct({
  args: Schema.optionalKey(Schema.Array(Schema.String)),
  command: Schema.optionalKey(Schema.Array(Schema.String)),
  env: Schema.optionalKey(Schema.Array(V1EnvVar)),
  envFrom: Schema.optionalKey(Schema.Array(V1EnvFromSource)),
  image: Schema.optionalKey(Schema.String),
  imagePullPolicy: Schema.optionalKey(Schema.String),
  lifecycle: Schema.optionalKey(V1Lifecycle),
  livenessProbe: Schema.optionalKey(V1Probe),
  name: Schema.String,
  ports: Schema.optionalKey(Schema.Array(V1ContainerPort)),
  readinessProbe: Schema.optionalKey(V1Probe),
  resizePolicy: Schema.optionalKey(Schema.Array(V1ContainerResizePolicy)),
  resources: Schema.optionalKey(V1ResourceRequirements),
  restartPolicy: Schema.optionalKey(Schema.String),
  restartPolicyRules: Schema.optionalKey(Schema.Array(V1ContainerRestartRule)),
  securityContext: Schema.optionalKey(V1SecurityContext),
  startupProbe: Schema.optionalKey(V1Probe),
  stdin: Schema.optionalKey(Schema.Boolean),
  stdinOnce: Schema.optionalKey(Schema.Boolean),
  targetContainerName: Schema.optionalKey(Schema.String),
  terminationMessagePath: Schema.optionalKey(Schema.String),
  terminationMessagePolicy: Schema.optionalKey(Schema.String),
  tty: Schema.optionalKey(Schema.Boolean),
  volumeDevices: Schema.optionalKey(Schema.Array(V1VolumeDevice)),
  volumeMounts: Schema.optionalKey(Schema.Array(V1VolumeMount)),
  workingDir: Schema.optionalKey(Schema.String),
});
export interface V1EphemeralContainer extends Schema.Schema.Type<typeof V1EphemeralContainer> {}

export const V1EvictionResponder = Schema.Struct({
  name: Schema.String,
  priority: Schema.Number,
});
export interface V1EvictionResponder extends Schema.Schema.Type<typeof V1EvictionResponder> {}

export const V1HostAlias = Schema.Struct({
  hostnames: Schema.optionalKey(Schema.Array(Schema.String)),
  ip: Schema.String,
});
export interface V1HostAlias extends Schema.Schema.Type<typeof V1HostAlias> {}

export const V1LocalObjectReference = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
});
export interface V1LocalObjectReference extends Schema.Schema.Type<typeof V1LocalObjectReference> {}

export const V1PodOS = Schema.Struct({
  name: Schema.String,
});
export interface V1PodOS extends Schema.Schema.Type<typeof V1PodOS> {}

export const V1PodReadinessGate = Schema.Struct({
  conditionType: Schema.String,
});
export interface V1PodReadinessGate extends Schema.Schema.Type<typeof V1PodReadinessGate> {}

export const V1PodResourceClaim = Schema.Struct({
  name: Schema.String,
  resourceClaimName: Schema.optionalKey(Schema.String),
  resourceClaimTemplateName: Schema.optionalKey(Schema.String),
});
export interface V1PodResourceClaim extends Schema.Schema.Type<typeof V1PodResourceClaim> {}

export const V1PodSchedulingGate = Schema.Struct({
  name: Schema.String,
});
export interface V1PodSchedulingGate extends Schema.Schema.Type<typeof V1PodSchedulingGate> {}

export const V1PodSchedulingGroup = Schema.Struct({
  podGroupName: Schema.optionalKey(Schema.String),
});
export interface V1PodSchedulingGroup extends Schema.Schema.Type<typeof V1PodSchedulingGroup> {}

export const V1Sysctl = Schema.Struct({
  name: Schema.String,
  value: Schema.String,
});
export interface V1Sysctl extends Schema.Schema.Type<typeof V1Sysctl> {}

export const V1PodSecurityContext = Schema.Struct({
  appArmorProfile: Schema.optionalKey(V1AppArmorProfile),
  fsGroup: Schema.optionalKey(Schema.Number),
  fsGroupChangePolicy: Schema.optionalKey(Schema.String),
  runAsGroup: Schema.optionalKey(Schema.Number),
  runAsNonRoot: Schema.optionalKey(Schema.Boolean),
  runAsUser: Schema.optionalKey(Schema.Number),
  seLinuxChangePolicy: Schema.optionalKey(Schema.String),
  seLinuxOptions: Schema.optionalKey(V1SELinuxOptions),
  seccompProfile: Schema.optionalKey(V1SeccompProfile),
  supplementalGroups: Schema.optionalKey(Schema.Array(Schema.Number)),
  supplementalGroupsPolicy: Schema.optionalKey(Schema.String),
  sysctls: Schema.optionalKey(Schema.Array(V1Sysctl)),
  windowsOptions: Schema.optionalKey(V1WindowsSecurityContextOptions),
});
export interface V1PodSecurityContext extends Schema.Schema.Type<typeof V1PodSecurityContext> {}

export const V1Toleration = Schema.Struct({
  effect: Schema.optionalKey(Schema.String),
  key: Schema.optionalKey(Schema.String),
  operator: Schema.optionalKey(Schema.String),
  tolerationSeconds: Schema.optionalKey(Schema.Number),
  value: Schema.optionalKey(Schema.String),
});
export interface V1Toleration extends Schema.Schema.Type<typeof V1Toleration> {}

export const V1TopologySpreadConstraint = Schema.Struct({
  labelSelector: Schema.optionalKey(V1LabelSelector),
  matchLabelKeys: Schema.optionalKey(Schema.Array(Schema.String)),
  maxSkew: Schema.Number,
  minDomains: Schema.optionalKey(Schema.Number),
  nodeAffinityPolicy: Schema.optionalKey(Schema.String),
  nodeTaintsPolicy: Schema.optionalKey(Schema.String),
  topologyKey: Schema.String,
  whenUnsatisfiable: Schema.String,
});
export interface V1TopologySpreadConstraint extends Schema.Schema.Type<typeof V1TopologySpreadConstraint> {}

export const V1AWSElasticBlockStoreVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  partition: Schema.optionalKey(Schema.Number),
  readOnly: Schema.optionalKey(Schema.Boolean),
  volumeID: Schema.String,
});
export interface V1AWSElasticBlockStoreVolumeSource extends Schema.Schema.Type<typeof V1AWSElasticBlockStoreVolumeSource> {}

export const V1AzureDiskVolumeSource = Schema.Struct({
  cachingMode: Schema.optionalKey(Schema.String),
  diskName: Schema.String,
  diskURI: Schema.String,
  fsType: Schema.optionalKey(Schema.String),
  kind: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
});
export interface V1AzureDiskVolumeSource extends Schema.Schema.Type<typeof V1AzureDiskVolumeSource> {}

export const V1AzureFileVolumeSource = Schema.Struct({
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretName: Schema.String,
  shareName: Schema.String,
});
export interface V1AzureFileVolumeSource extends Schema.Schema.Type<typeof V1AzureFileVolumeSource> {}

export const V1CephFSVolumeSource = Schema.Struct({
  monitors: Schema.Array(Schema.String),
  path: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretFile: Schema.optionalKey(Schema.String),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
  user: Schema.optionalKey(Schema.String),
});
export interface V1CephFSVolumeSource extends Schema.Schema.Type<typeof V1CephFSVolumeSource> {}

export const V1CinderVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
  volumeID: Schema.String,
});
export interface V1CinderVolumeSource extends Schema.Schema.Type<typeof V1CinderVolumeSource> {}

export const V1KeyToPath = Schema.Struct({
  key: Schema.String,
  mode: Schema.optionalKey(Schema.Number),
  path: Schema.String,
  user: Schema.optionalKey(Schema.Number),
});
export interface V1KeyToPath extends Schema.Schema.Type<typeof V1KeyToPath> {}

export const V1ConfigMapVolumeSource = Schema.Struct({
  defaultMode: Schema.optionalKey(Schema.Number),
  defaultUser: Schema.optionalKey(Schema.Number),
  items: Schema.optionalKey(Schema.Array(V1KeyToPath)),
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1ConfigMapVolumeSource extends Schema.Schema.Type<typeof V1ConfigMapVolumeSource> {}

export const V1CSIVolumeSource = Schema.Struct({
  driver: Schema.String,
  fsType: Schema.optionalKey(Schema.String),
  nodePublishSecretRef: Schema.optionalKey(V1LocalObjectReference),
  readOnly: Schema.optionalKey(Schema.Boolean),
  volumeAttributes: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
});
export interface V1CSIVolumeSource extends Schema.Schema.Type<typeof V1CSIVolumeSource> {}

export const V1DownwardAPIVolumeFile = Schema.Struct({
  fieldRef: Schema.optionalKey(V1ObjectFieldSelector),
  mode: Schema.optionalKey(Schema.Number),
  path: Schema.String,
  resourceFieldRef: Schema.optionalKey(V1ResourceFieldSelector),
  user: Schema.optionalKey(Schema.Number),
});
export interface V1DownwardAPIVolumeFile extends Schema.Schema.Type<typeof V1DownwardAPIVolumeFile> {}

export const V1DownwardAPIVolumeSource = Schema.Struct({
  defaultMode: Schema.optionalKey(Schema.Number),
  defaultUser: Schema.optionalKey(Schema.Number),
  items: Schema.optionalKey(Schema.Array(V1DownwardAPIVolumeFile)),
});
export interface V1DownwardAPIVolumeSource extends Schema.Schema.Type<typeof V1DownwardAPIVolumeSource> {}

export const V1EmptyDirVolumeSource = Schema.Struct({
  medium: Schema.optionalKey(Schema.String),
  mode: Schema.optionalKey(Schema.Number),
  sizeLimit: Schema.optionalKey(Quantity),
});
export interface V1EmptyDirVolumeSource extends Schema.Schema.Type<typeof V1EmptyDirVolumeSource> {}

export const V1TypedLocalObjectReference = Schema.Struct({
  apiGroup: Schema.optionalKey(Schema.String),
  kind: Schema.String,
  name: Schema.String,
});
export interface V1TypedLocalObjectReference extends Schema.Schema.Type<typeof V1TypedLocalObjectReference> {}

export const V1TypedObjectReference = Schema.Struct({
  apiGroup: Schema.optionalKey(Schema.String),
  kind: Schema.String,
  name: Schema.String,
  namespace: Schema.optionalKey(Schema.String),
});
export interface V1TypedObjectReference extends Schema.Schema.Type<typeof V1TypedObjectReference> {}

export const V1VolumeResourceRequirements = Schema.Struct({
  limits: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  requests: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
});
export interface V1VolumeResourceRequirements extends Schema.Schema.Type<typeof V1VolumeResourceRequirements> {}

export const V1PersistentVolumeClaimSpec = Schema.Struct({
  accessModes: Schema.optionalKey(Schema.Array(Schema.String)),
  dataSource: Schema.optionalKey(V1TypedLocalObjectReference),
  dataSourceRef: Schema.optionalKey(V1TypedObjectReference),
  resources: Schema.optionalKey(V1VolumeResourceRequirements),
  selector: Schema.optionalKey(V1LabelSelector),
  storageClassName: Schema.optionalKey(Schema.String),
  volumeAttributesClassName: Schema.optionalKey(Schema.String),
  volumeMode: Schema.optionalKey(Schema.String),
  volumeName: Schema.optionalKey(Schema.String),
});
export interface V1PersistentVolumeClaimSpec extends Schema.Schema.Type<typeof V1PersistentVolumeClaimSpec> {}

export const V1PersistentVolumeClaimTemplate = Schema.Struct({
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1PersistentVolumeClaimSpec,
});
export interface V1PersistentVolumeClaimTemplate extends Schema.Schema.Type<typeof V1PersistentVolumeClaimTemplate> {}

export const V1EphemeralVolumeSource = Schema.Struct({
  volumeClaimTemplate: Schema.optionalKey(V1PersistentVolumeClaimTemplate),
});
export interface V1EphemeralVolumeSource extends Schema.Schema.Type<typeof V1EphemeralVolumeSource> {}

export const V1FCVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  lun: Schema.optionalKey(Schema.Number),
  readOnly: Schema.optionalKey(Schema.Boolean),
  targetWWNs: Schema.optionalKey(Schema.Array(Schema.String)),
  wwids: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1FCVolumeSource extends Schema.Schema.Type<typeof V1FCVolumeSource> {}

export const V1FlexVolumeSource = Schema.Struct({
  driver: Schema.String,
  fsType: Schema.optionalKey(Schema.String),
  options: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
});
export interface V1FlexVolumeSource extends Schema.Schema.Type<typeof V1FlexVolumeSource> {}

export const V1FlockerVolumeSource = Schema.Struct({
  datasetName: Schema.optionalKey(Schema.String),
  datasetUUID: Schema.optionalKey(Schema.String),
});
export interface V1FlockerVolumeSource extends Schema.Schema.Type<typeof V1FlockerVolumeSource> {}

export const V1GCEPersistentDiskVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  partition: Schema.optionalKey(Schema.Number),
  pdName: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
});
export interface V1GCEPersistentDiskVolumeSource extends Schema.Schema.Type<typeof V1GCEPersistentDiskVolumeSource> {}

export const V1GitRepoVolumeSource = Schema.Struct({
  directory: Schema.optionalKey(Schema.String),
  repository: Schema.String,
  revision: Schema.optionalKey(Schema.String),
});
export interface V1GitRepoVolumeSource extends Schema.Schema.Type<typeof V1GitRepoVolumeSource> {}

export const V1GlusterfsVolumeSource = Schema.Struct({
  endpoints: Schema.String,
  path: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
});
export interface V1GlusterfsVolumeSource extends Schema.Schema.Type<typeof V1GlusterfsVolumeSource> {}

export const V1HostPathVolumeSource = Schema.Struct({
  path: Schema.String,
  type: Schema.optionalKey(Schema.String),
});
export interface V1HostPathVolumeSource extends Schema.Schema.Type<typeof V1HostPathVolumeSource> {}

export const V1ImageVolumeSource = Schema.Struct({
  pullPolicy: Schema.optionalKey(Schema.String),
  reference: Schema.optionalKey(Schema.String),
});
export interface V1ImageVolumeSource extends Schema.Schema.Type<typeof V1ImageVolumeSource> {}

export const V1ISCSIVolumeSource = Schema.Struct({
  chapAuthDiscovery: Schema.optionalKey(Schema.Boolean),
  chapAuthSession: Schema.optionalKey(Schema.Boolean),
  fsType: Schema.optionalKey(Schema.String),
  initiatorName: Schema.optionalKey(Schema.String),
  iqn: Schema.String,
  iscsiInterface: Schema.optionalKey(Schema.String),
  lun: Schema.Number,
  portals: Schema.optionalKey(Schema.Array(Schema.String)),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
  targetPortal: Schema.String,
});
export interface V1ISCSIVolumeSource extends Schema.Schema.Type<typeof V1ISCSIVolumeSource> {}

export const V1NFSVolumeSource = Schema.Struct({
  path: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
  server: Schema.String,
});
export interface V1NFSVolumeSource extends Schema.Schema.Type<typeof V1NFSVolumeSource> {}

export const V1PersistentVolumeClaimVolumeSource = Schema.Struct({
  claimName: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
});
export interface V1PersistentVolumeClaimVolumeSource extends Schema.Schema.Type<typeof V1PersistentVolumeClaimVolumeSource> {}

export const V1PhotonPersistentDiskVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  pdID: Schema.String,
});
export interface V1PhotonPersistentDiskVolumeSource extends Schema.Schema.Type<typeof V1PhotonPersistentDiskVolumeSource> {}

export const V1PortworxVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  volumeID: Schema.String,
});
export interface V1PortworxVolumeSource extends Schema.Schema.Type<typeof V1PortworxVolumeSource> {}

export const V1ClusterTrustBundleProjection = Schema.Struct({
  labelSelector: Schema.optionalKey(V1LabelSelector),
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
  path: Schema.String,
  signerName: Schema.optionalKey(Schema.String),
  user: Schema.optionalKey(Schema.Number),
});
export interface V1ClusterTrustBundleProjection extends Schema.Schema.Type<typeof V1ClusterTrustBundleProjection> {}

export const V1ConfigMapProjection = Schema.Struct({
  items: Schema.optionalKey(Schema.Array(V1KeyToPath)),
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1ConfigMapProjection extends Schema.Schema.Type<typeof V1ConfigMapProjection> {}

export const V1DownwardAPIProjection = Schema.Struct({
  items: Schema.optionalKey(Schema.Array(V1DownwardAPIVolumeFile)),
});
export interface V1DownwardAPIProjection extends Schema.Schema.Type<typeof V1DownwardAPIProjection> {}

export const V1PodCertificateProjection = Schema.Struct({
  certificateChainPath: Schema.optionalKey(Schema.String),
  credentialBundlePath: Schema.optionalKey(Schema.String),
  keyPath: Schema.optionalKey(Schema.String),
  keyType: Schema.String,
  maxExpirationSeconds: Schema.optionalKey(Schema.Number),
  signerName: Schema.String,
  user: Schema.optionalKey(Schema.Number),
  userAnnotations: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
});
export interface V1PodCertificateProjection extends Schema.Schema.Type<typeof V1PodCertificateProjection> {}

export const V1SecretProjection = Schema.Struct({
  items: Schema.optionalKey(Schema.Array(V1KeyToPath)),
  name: Schema.optionalKey(Schema.String),
  optional: Schema.optionalKey(Schema.Boolean),
});
export interface V1SecretProjection extends Schema.Schema.Type<typeof V1SecretProjection> {}

export const V1ServiceAccountTokenProjection = Schema.Struct({
  audience: Schema.optionalKey(Schema.String),
  expirationSeconds: Schema.optionalKey(Schema.Number),
  path: Schema.String,
  user: Schema.optionalKey(Schema.Number),
});
export interface V1ServiceAccountTokenProjection extends Schema.Schema.Type<typeof V1ServiceAccountTokenProjection> {}

export const V1VolumeProjection = Schema.Struct({
  clusterTrustBundle: Schema.optionalKey(V1ClusterTrustBundleProjection),
  configMap: Schema.optionalKey(V1ConfigMapProjection),
  downwardAPI: Schema.optionalKey(V1DownwardAPIProjection),
  podCertificate: Schema.optionalKey(V1PodCertificateProjection),
  secret: Schema.optionalKey(V1SecretProjection),
  serviceAccountToken: Schema.optionalKey(V1ServiceAccountTokenProjection),
});
export interface V1VolumeProjection extends Schema.Schema.Type<typeof V1VolumeProjection> {}

export const V1ProjectedVolumeSource = Schema.Struct({
  defaultMode: Schema.optionalKey(Schema.Number),
  defaultUser: Schema.optionalKey(Schema.Number),
  sources: Schema.optionalKey(Schema.Array(V1VolumeProjection)),
});
export interface V1ProjectedVolumeSource extends Schema.Schema.Type<typeof V1ProjectedVolumeSource> {}

export const V1QuobyteVolumeSource = Schema.Struct({
  group: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  registry: Schema.String,
  tenant: Schema.optionalKey(Schema.String),
  user: Schema.optionalKey(Schema.String),
  volume: Schema.String,
});
export interface V1QuobyteVolumeSource extends Schema.Schema.Type<typeof V1QuobyteVolumeSource> {}

export const V1RBDVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  image: Schema.String,
  keyring: Schema.optionalKey(Schema.String),
  monitors: Schema.Array(Schema.String),
  pool: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
  user: Schema.optionalKey(Schema.String),
});
export interface V1RBDVolumeSource extends Schema.Schema.Type<typeof V1RBDVolumeSource> {}

export const V1ScaleIOVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  gateway: Schema.String,
  protectionDomain: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: V1LocalObjectReference,
  sslEnabled: Schema.optionalKey(Schema.Boolean),
  storageMode: Schema.optionalKey(Schema.String),
  storagePool: Schema.optionalKey(Schema.String),
  system: Schema.String,
  volumeName: Schema.optionalKey(Schema.String),
});
export interface V1ScaleIOVolumeSource extends Schema.Schema.Type<typeof V1ScaleIOVolumeSource> {}

export const V1SecretVolumeSource = Schema.Struct({
  defaultMode: Schema.optionalKey(Schema.Number),
  defaultUser: Schema.optionalKey(Schema.Number),
  items: Schema.optionalKey(Schema.Array(V1KeyToPath)),
  optional: Schema.optionalKey(Schema.Boolean),
  secretName: Schema.optionalKey(Schema.String),
});
export interface V1SecretVolumeSource extends Schema.Schema.Type<typeof V1SecretVolumeSource> {}

export const V1StorageOSVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1LocalObjectReference),
  volumeName: Schema.optionalKey(Schema.String),
  volumeNamespace: Schema.optionalKey(Schema.String),
});
export interface V1StorageOSVolumeSource extends Schema.Schema.Type<typeof V1StorageOSVolumeSource> {}

export const V1VsphereVirtualDiskVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  storagePolicyID: Schema.optionalKey(Schema.String),
  storagePolicyName: Schema.optionalKey(Schema.String),
  volumePath: Schema.String,
});
export interface V1VsphereVirtualDiskVolumeSource extends Schema.Schema.Type<typeof V1VsphereVirtualDiskVolumeSource> {}

export const V1Volume = Schema.Struct({
  awsElasticBlockStore: Schema.optionalKey(V1AWSElasticBlockStoreVolumeSource),
  azureDisk: Schema.optionalKey(V1AzureDiskVolumeSource),
  azureFile: Schema.optionalKey(V1AzureFileVolumeSource),
  cephfs: Schema.optionalKey(V1CephFSVolumeSource),
  cinder: Schema.optionalKey(V1CinderVolumeSource),
  configMap: Schema.optionalKey(V1ConfigMapVolumeSource),
  csi: Schema.optionalKey(V1CSIVolumeSource),
  downwardAPI: Schema.optionalKey(V1DownwardAPIVolumeSource),
  emptyDir: Schema.optionalKey(V1EmptyDirVolumeSource),
  ephemeral: Schema.optionalKey(V1EphemeralVolumeSource),
  fc: Schema.optionalKey(V1FCVolumeSource),
  flexVolume: Schema.optionalKey(V1FlexVolumeSource),
  flocker: Schema.optionalKey(V1FlockerVolumeSource),
  gcePersistentDisk: Schema.optionalKey(V1GCEPersistentDiskVolumeSource),
  gitRepo: Schema.optionalKey(V1GitRepoVolumeSource),
  glusterfs: Schema.optionalKey(V1GlusterfsVolumeSource),
  hostPath: Schema.optionalKey(V1HostPathVolumeSource),
  image: Schema.optionalKey(V1ImageVolumeSource),
  iscsi: Schema.optionalKey(V1ISCSIVolumeSource),
  name: Schema.String,
  nfs: Schema.optionalKey(V1NFSVolumeSource),
  persistentVolumeClaim: Schema.optionalKey(V1PersistentVolumeClaimVolumeSource),
  photonPersistentDisk: Schema.optionalKey(V1PhotonPersistentDiskVolumeSource),
  portworxVolume: Schema.optionalKey(V1PortworxVolumeSource),
  projected: Schema.optionalKey(V1ProjectedVolumeSource),
  quobyte: Schema.optionalKey(V1QuobyteVolumeSource),
  rbd: Schema.optionalKey(V1RBDVolumeSource),
  scaleIO: Schema.optionalKey(V1ScaleIOVolumeSource),
  secret: Schema.optionalKey(V1SecretVolumeSource),
  storageos: Schema.optionalKey(V1StorageOSVolumeSource),
  vsphereVolume: Schema.optionalKey(V1VsphereVirtualDiskVolumeSource),
});
export interface V1Volume extends Schema.Schema.Type<typeof V1Volume> {}

export const V1PodSpec = Schema.Struct({
  activeDeadlineSeconds: Schema.optionalKey(Schema.Number),
  affinity: Schema.optionalKey(V1Affinity),
  automountServiceAccountToken: Schema.optionalKey(Schema.Boolean),
  containers: Schema.Array(V1Container),
  dnsConfig: Schema.optionalKey(V1PodDNSConfig),
  dnsPolicy: Schema.optionalKey(Schema.String),
  enableServiceLinks: Schema.optionalKey(Schema.Boolean),
  ephemeralContainers: Schema.optionalKey(Schema.Array(V1EphemeralContainer)),
  evictionResponders: Schema.optionalKey(Schema.Array(V1EvictionResponder)),
  hostAliases: Schema.optionalKey(Schema.Array(V1HostAlias)),
  hostIPC: Schema.optionalKey(Schema.Boolean),
  hostNetwork: Schema.optionalKey(Schema.Boolean),
  hostPID: Schema.optionalKey(Schema.Boolean),
  hostUsers: Schema.optionalKey(Schema.Boolean),
  hostname: Schema.optionalKey(Schema.String),
  hostnameOverride: Schema.optionalKey(Schema.String),
  imagePullSecrets: Schema.optionalKey(Schema.Array(V1LocalObjectReference)),
  initContainers: Schema.optionalKey(Schema.Array(V1Container)),
  nodeName: Schema.optionalKey(Schema.String),
  nodeSelector: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  os: Schema.optionalKey(V1PodOS),
  overhead: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  preemptionPolicy: Schema.optionalKey(Schema.String),
  priority: Schema.optionalKey(Schema.Number),
  priorityClassName: Schema.optionalKey(Schema.String),
  readinessGates: Schema.optionalKey(Schema.Array(V1PodReadinessGate)),
  resourceClaims: Schema.optionalKey(Schema.Array(V1PodResourceClaim)),
  resources: Schema.optionalKey(V1ResourceRequirements),
  restartPolicy: Schema.optionalKey(Schema.String),
  runtimeClassName: Schema.optionalKey(Schema.String),
  schedulerName: Schema.optionalKey(Schema.String),
  schedulingGates: Schema.optionalKey(Schema.Array(V1PodSchedulingGate)),
  schedulingGroup: Schema.optionalKey(V1PodSchedulingGroup),
  securityContext: Schema.optionalKey(V1PodSecurityContext),
  serviceAccount: Schema.optionalKey(Schema.String),
  serviceAccountName: Schema.optionalKey(Schema.String),
  setHostnameAsFQDN: Schema.optionalKey(Schema.Boolean),
  shareProcessNamespace: Schema.optionalKey(Schema.Boolean),
  subdomain: Schema.optionalKey(Schema.String),
  terminationGracePeriodSeconds: Schema.optionalKey(Schema.Number),
  tolerations: Schema.optionalKey(Schema.Array(V1Toleration)),
  topologySpreadConstraints: Schema.optionalKey(Schema.Array(V1TopologySpreadConstraint)),
  volumes: Schema.optionalKey(Schema.Array(V1Volume)),
});
export interface V1PodSpec extends Schema.Schema.Type<typeof V1PodSpec> {}

export const V1PodTemplateSpec = Schema.Struct({
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1PodSpec),
});
export interface V1PodTemplateSpec extends Schema.Schema.Type<typeof V1PodTemplateSpec> {}

export const V1RollingUpdateDaemonSet = Schema.Struct({
  maxSurge: Schema.optionalKey(IntOrString),
  maxUnavailable: Schema.optionalKey(IntOrString),
});
export interface V1RollingUpdateDaemonSet extends Schema.Schema.Type<typeof V1RollingUpdateDaemonSet> {}

export const V1DaemonSetUpdateStrategy = Schema.Struct({
  rollingUpdate: Schema.optionalKey(V1RollingUpdateDaemonSet),
  type: Schema.optionalKey(Schema.String),
});
export interface V1DaemonSetUpdateStrategy extends Schema.Schema.Type<typeof V1DaemonSetUpdateStrategy> {}

export const V1DaemonSetSpec = Schema.Struct({
  minReadySeconds: Schema.optionalKey(Schema.Number),
  revisionHistoryLimit: Schema.optionalKey(Schema.Number),
  selector: V1LabelSelector,
  template: V1PodTemplateSpec,
  updateStrategy: Schema.optionalKey(V1DaemonSetUpdateStrategy),
});
export interface V1DaemonSetSpec extends Schema.Schema.Type<typeof V1DaemonSetSpec> {}

export const V1DaemonSetCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
});
export interface V1DaemonSetCondition extends Schema.Schema.Type<typeof V1DaemonSetCondition> {}

export const V1DaemonSetStatus = Schema.Struct({
  collisionCount: Schema.optionalKey(Schema.Number),
  conditions: Schema.optionalKey(Schema.Array(V1DaemonSetCondition)),
  currentNumberScheduled: Schema.Number,
  desiredNumberScheduled: Schema.Number,
  numberAvailable: Schema.optionalKey(Schema.Number),
  numberMisscheduled: Schema.Number,
  numberReady: Schema.Number,
  numberUnavailable: Schema.optionalKey(Schema.Number),
  observedGeneration: Schema.optionalKey(Schema.Number),
  updatedNumberScheduled: Schema.optionalKey(Schema.Number),
});
export interface V1DaemonSetStatus extends Schema.Schema.Type<typeof V1DaemonSetStatus> {}

export const V1DaemonSet = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apps/v1")),
  kind: Schema.optionalKey(Schema.Literal("DaemonSet")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1DaemonSetSpec,
  status: Schema.optionalKey(V1DaemonSetStatus),
});
export interface V1DaemonSet extends Schema.Schema.Type<typeof V1DaemonSet> {}

export const V1RollingUpdateDeployment = Schema.Struct({
  maxSurge: Schema.optionalKey(IntOrString),
  maxUnavailable: Schema.optionalKey(IntOrString),
});
export interface V1RollingUpdateDeployment extends Schema.Schema.Type<typeof V1RollingUpdateDeployment> {}

export const V1DeploymentStrategy = Schema.Struct({
  rollingUpdate: Schema.optionalKey(V1RollingUpdateDeployment),
  type: Schema.optionalKey(Schema.String),
});
export interface V1DeploymentStrategy extends Schema.Schema.Type<typeof V1DeploymentStrategy> {}

export const V1DeploymentSpec = Schema.Struct({
  minReadySeconds: Schema.optionalKey(Schema.Number),
  paused: Schema.optionalKey(Schema.Boolean),
  progressDeadlineSeconds: Schema.optionalKey(Schema.Number),
  replicas: Schema.optionalKey(Schema.Number),
  revisionHistoryLimit: Schema.optionalKey(Schema.Number),
  selector: V1LabelSelector,
  strategy: Schema.optionalKey(V1DeploymentStrategy),
  template: V1PodTemplateSpec,
});
export interface V1DeploymentSpec extends Schema.Schema.Type<typeof V1DeploymentSpec> {}

export const V1DeploymentCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  lastUpdateTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
});
export interface V1DeploymentCondition extends Schema.Schema.Type<typeof V1DeploymentCondition> {}

export const V1DeploymentStatus = Schema.Struct({
  availableReplicas: Schema.optionalKey(Schema.Number),
  collisionCount: Schema.optionalKey(Schema.Number),
  conditions: Schema.optionalKey(Schema.Array(V1DeploymentCondition)),
  observedGeneration: Schema.optionalKey(Schema.Number),
  readyReplicas: Schema.optionalKey(Schema.Number),
  replicas: Schema.optionalKey(Schema.Number),
  terminatingReplicas: Schema.optionalKey(Schema.Number),
  unavailableReplicas: Schema.optionalKey(Schema.Number),
  updatedReplicas: Schema.optionalKey(Schema.Number),
});
export interface V1DeploymentStatus extends Schema.Schema.Type<typeof V1DeploymentStatus> {}

export const V1Deployment = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apps/v1")),
  kind: Schema.optionalKey(Schema.Literal("Deployment")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1DeploymentSpec,
  status: Schema.optionalKey(V1DeploymentStatus),
});
export interface V1Deployment extends Schema.Schema.Type<typeof V1Deployment> {}

export const V1RollingUpdateStatefulSetStrategy = Schema.Struct({
  maxUnavailable: Schema.optionalKey(IntOrString),
  partition: Schema.optionalKey(Schema.Number),
});
export interface V1RollingUpdateStatefulSetStrategy extends Schema.Schema.Type<typeof V1RollingUpdateStatefulSetStrategy> {}

export const V1StatefulSetOrdinals = Schema.Struct({
  start: Schema.optionalKey(Schema.Number),
});
export interface V1StatefulSetOrdinals extends Schema.Schema.Type<typeof V1StatefulSetOrdinals> {}

export const V1StatefulSetPersistentVolumeClaimRetentionPolicy = Schema.Struct({
  whenDeleted: Schema.optionalKey(Schema.String),
  whenScaled: Schema.optionalKey(Schema.String),
});
export interface V1StatefulSetPersistentVolumeClaimRetentionPolicy extends Schema.Schema.Type<typeof V1StatefulSetPersistentVolumeClaimRetentionPolicy> {}

export const V1StatefulSetUpdateStrategy = Schema.Struct({
  rollingUpdate: Schema.optionalKey(V1RollingUpdateStatefulSetStrategy),
  type: Schema.optionalKey(Schema.String),
});
export interface V1StatefulSetUpdateStrategy extends Schema.Schema.Type<typeof V1StatefulSetUpdateStrategy> {}

export const V1PersistentVolumeClaimCondition = Schema.Struct({
  lastProbeTime: Schema.optionalKey(V1Time),
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1PersistentVolumeClaimCondition extends Schema.Schema.Type<typeof V1PersistentVolumeClaimCondition> {}

export const V1VolumeHealthCondition = Schema.Struct({
  message: Schema.optionalKey(Schema.String),
  reason: Schema.String,
  status: Schema.String,
});
export interface V1VolumeHealthCondition extends Schema.Schema.Type<typeof V1VolumeHealthCondition> {}

export const V1VolumeHealthStatus = Schema.Struct({
  healthConditions: Schema.optionalKey(Schema.Array(V1VolumeHealthCondition)),
  lastTransitionTime: Schema.optionalKey(V1Time),
});
export interface V1VolumeHealthStatus extends Schema.Schema.Type<typeof V1VolumeHealthStatus> {}

export const V1ModifyVolumeStatus = Schema.Struct({
  status: Schema.String,
  targetVolumeAttributesClassName: Schema.optionalKey(Schema.String),
});
export interface V1ModifyVolumeStatus extends Schema.Schema.Type<typeof V1ModifyVolumeStatus> {}

export const V1PersistentVolumeClaimStatus = Schema.Struct({
  accessModes: Schema.optionalKey(Schema.Array(Schema.String)),
  allocatedResourceStatuses: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  allocatedResources: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  capacity: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  conditions: Schema.optionalKey(Schema.Array(V1PersistentVolumeClaimCondition)),
  currentVolumeAttributesClassName: Schema.optionalKey(Schema.String),
  healthStatus: Schema.optionalKey(V1VolumeHealthStatus),
  modifyVolumeStatus: Schema.optionalKey(V1ModifyVolumeStatus),
  phase: Schema.optionalKey(Schema.String),
});
export interface V1PersistentVolumeClaimStatus extends Schema.Schema.Type<typeof V1PersistentVolumeClaimStatus> {}

export const V1PersistentVolumeClaim = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("PersistentVolumeClaim")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1PersistentVolumeClaimSpec),
  status: Schema.optionalKey(V1PersistentVolumeClaimStatus),
});
export interface V1PersistentVolumeClaim extends Schema.Schema.Type<typeof V1PersistentVolumeClaim> {}

export const V1StatefulSetSpec = Schema.Struct({
  minReadySeconds: Schema.optionalKey(Schema.Number),
  ordinals: Schema.optionalKey(V1StatefulSetOrdinals),
  persistentVolumeClaimRetentionPolicy: Schema.optionalKey(V1StatefulSetPersistentVolumeClaimRetentionPolicy),
  podManagementPolicy: Schema.optionalKey(Schema.String),
  replicas: Schema.optionalKey(Schema.Number),
  revisionHistoryLimit: Schema.optionalKey(Schema.Number),
  selector: V1LabelSelector,
  serviceName: Schema.optionalKey(Schema.String),
  template: V1PodTemplateSpec,
  updateStrategy: Schema.optionalKey(V1StatefulSetUpdateStrategy),
  volumeClaimTemplates: Schema.optionalKey(Schema.Array(V1PersistentVolumeClaim)),
});
export interface V1StatefulSetSpec extends Schema.Schema.Type<typeof V1StatefulSetSpec> {}

export const V1StatefulSetCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
});
export interface V1StatefulSetCondition extends Schema.Schema.Type<typeof V1StatefulSetCondition> {}

export const V1StatefulSetStatus = Schema.Struct({
  availableReplicas: Schema.optionalKey(Schema.Number),
  collisionCount: Schema.optionalKey(Schema.Number),
  conditions: Schema.optionalKey(Schema.Array(V1StatefulSetCondition)),
  currentReplicas: Schema.optionalKey(Schema.Number),
  currentRevision: Schema.optionalKey(Schema.String),
  observedGeneration: Schema.optionalKey(Schema.Number),
  readyReplicas: Schema.optionalKey(Schema.Number),
  replicas: Schema.Number,
  updateRevision: Schema.optionalKey(Schema.String),
  updatedReplicas: Schema.optionalKey(Schema.Number),
});
export interface V1StatefulSetStatus extends Schema.Schema.Type<typeof V1StatefulSetStatus> {}

export const V1StatefulSet = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apps/v1")),
  kind: Schema.optionalKey(Schema.Literal("StatefulSet")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1StatefulSetSpec,
  status: Schema.optionalKey(V1StatefulSetStatus),
});
export interface V1StatefulSet extends Schema.Schema.Type<typeof V1StatefulSet> {}

export const V2MetricTarget = Schema.Struct({
  averageUtilization: Schema.optionalKey(Schema.Number),
  averageValue: Schema.optionalKey(Quantity),
  type: Schema.String,
  value: Schema.optionalKey(Quantity),
});
export interface V2MetricTarget extends Schema.Schema.Type<typeof V2MetricTarget> {}

export const V2ContainerResourceMetricSource = Schema.Struct({
  container: Schema.String,
  name: Schema.String,
  target: V2MetricTarget,
});
export interface V2ContainerResourceMetricSource extends Schema.Schema.Type<typeof V2ContainerResourceMetricSource> {}

export const V2MetricValueStatus = Schema.Struct({
  averageUtilization: Schema.optionalKey(Schema.Number),
  averageValue: Schema.optionalKey(Quantity),
  value: Schema.optionalKey(Quantity),
});
export interface V2MetricValueStatus extends Schema.Schema.Type<typeof V2MetricValueStatus> {}

export const V2ContainerResourceMetricStatus = Schema.Struct({
  container: Schema.String,
  current: V2MetricValueStatus,
  name: Schema.String,
});
export interface V2ContainerResourceMetricStatus extends Schema.Schema.Type<typeof V2ContainerResourceMetricStatus> {}

export const V2CrossVersionObjectReference = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  kind: Schema.String,
  name: Schema.String,
});
export interface V2CrossVersionObjectReference extends Schema.Schema.Type<typeof V2CrossVersionObjectReference> {}

export const V2MetricIdentifier = Schema.Struct({
  name: Schema.String,
  selector: Schema.optionalKey(V1LabelSelector),
});
export interface V2MetricIdentifier extends Schema.Schema.Type<typeof V2MetricIdentifier> {}

export const V2ExternalMetricSource = Schema.Struct({
  metric: V2MetricIdentifier,
  target: V2MetricTarget,
});
export interface V2ExternalMetricSource extends Schema.Schema.Type<typeof V2ExternalMetricSource> {}

export const V2ExternalMetricStatus = Schema.Struct({
  current: V2MetricValueStatus,
  metric: V2MetricIdentifier,
});
export interface V2ExternalMetricStatus extends Schema.Schema.Type<typeof V2ExternalMetricStatus> {}

export const V2HPAScalingPolicy = Schema.Struct({
  periodSeconds: Schema.Number,
  type: Schema.String,
  value: Schema.Number,
});
export interface V2HPAScalingPolicy extends Schema.Schema.Type<typeof V2HPAScalingPolicy> {}

export const V2HPAScalingRules = Schema.Struct({
  policies: Schema.optionalKey(Schema.Array(V2HPAScalingPolicy)),
  selectPolicy: Schema.optionalKey(Schema.String),
  stabilizationWindowSeconds: Schema.optionalKey(Schema.Number),
  tolerance: Schema.optionalKey(Quantity),
});
export interface V2HPAScalingRules extends Schema.Schema.Type<typeof V2HPAScalingRules> {}

export const V2HorizontalPodAutoscalerBehavior = Schema.Struct({
  scaleDown: Schema.optionalKey(V2HPAScalingRules),
  scaleUp: Schema.optionalKey(V2HPAScalingRules),
});
export interface V2HorizontalPodAutoscalerBehavior extends Schema.Schema.Type<typeof V2HorizontalPodAutoscalerBehavior> {}

export const V2ObjectMetricSource = Schema.Struct({
  describedObject: V2CrossVersionObjectReference,
  metric: V2MetricIdentifier,
  target: V2MetricTarget,
});
export interface V2ObjectMetricSource extends Schema.Schema.Type<typeof V2ObjectMetricSource> {}

export const V2PodsMetricSource = Schema.Struct({
  metric: V2MetricIdentifier,
  target: V2MetricTarget,
});
export interface V2PodsMetricSource extends Schema.Schema.Type<typeof V2PodsMetricSource> {}

export const V2ResourceMetricSource = Schema.Struct({
  name: Schema.String,
  target: V2MetricTarget,
});
export interface V2ResourceMetricSource extends Schema.Schema.Type<typeof V2ResourceMetricSource> {}

export const V2MetricSpec = Schema.Struct({
  containerResource: Schema.optionalKey(V2ContainerResourceMetricSource),
  external: Schema.optionalKey(V2ExternalMetricSource),
  object: Schema.optionalKey(V2ObjectMetricSource),
  pods: Schema.optionalKey(V2PodsMetricSource),
  resource: Schema.optionalKey(V2ResourceMetricSource),
  type: Schema.String,
});
export interface V2MetricSpec extends Schema.Schema.Type<typeof V2MetricSpec> {}

export const V2HorizontalPodAutoscalerSpec = Schema.Struct({
  behavior: Schema.optionalKey(V2HorizontalPodAutoscalerBehavior),
  maxReplicas: Schema.Number,
  metrics: Schema.optionalKey(Schema.Array(V2MetricSpec)),
  minReplicas: Schema.optionalKey(Schema.Number),
  scaleTargetRef: V2CrossVersionObjectReference,
});
export interface V2HorizontalPodAutoscalerSpec extends Schema.Schema.Type<typeof V2HorizontalPodAutoscalerSpec> {}

export const V2HorizontalPodAutoscalerCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  observedGeneration: Schema.optionalKey(Schema.Number),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V2HorizontalPodAutoscalerCondition extends Schema.Schema.Type<typeof V2HorizontalPodAutoscalerCondition> {}

export const V2ObjectMetricStatus = Schema.Struct({
  current: V2MetricValueStatus,
  describedObject: V2CrossVersionObjectReference,
  metric: V2MetricIdentifier,
});
export interface V2ObjectMetricStatus extends Schema.Schema.Type<typeof V2ObjectMetricStatus> {}

export const V2PodsMetricStatus = Schema.Struct({
  current: V2MetricValueStatus,
  metric: V2MetricIdentifier,
});
export interface V2PodsMetricStatus extends Schema.Schema.Type<typeof V2PodsMetricStatus> {}

export const V2ResourceMetricStatus = Schema.Struct({
  current: V2MetricValueStatus,
  name: Schema.String,
});
export interface V2ResourceMetricStatus extends Schema.Schema.Type<typeof V2ResourceMetricStatus> {}

export const V2MetricStatus = Schema.Struct({
  containerResource: Schema.optionalKey(V2ContainerResourceMetricStatus),
  external: Schema.optionalKey(V2ExternalMetricStatus),
  object: Schema.optionalKey(V2ObjectMetricStatus),
  pods: Schema.optionalKey(V2PodsMetricStatus),
  resource: Schema.optionalKey(V2ResourceMetricStatus),
  type: Schema.String,
});
export interface V2MetricStatus extends Schema.Schema.Type<typeof V2MetricStatus> {}

export const V2HorizontalPodAutoscalerStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V2HorizontalPodAutoscalerCondition)),
  currentMetrics: Schema.optionalKey(Schema.Array(V2MetricStatus)),
  currentReplicas: Schema.optionalKey(Schema.Number),
  desiredReplicas: Schema.Number,
  lastScaleTime: Schema.optionalKey(V1Time),
  observedGeneration: Schema.optionalKey(Schema.Number),
});
export interface V2HorizontalPodAutoscalerStatus extends Schema.Schema.Type<typeof V2HorizontalPodAutoscalerStatus> {}

export const V2HorizontalPodAutoscaler = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("autoscaling/v2")),
  kind: Schema.optionalKey(Schema.Literal("HorizontalPodAutoscaler")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V2HorizontalPodAutoscalerSpec,
  status: Schema.optionalKey(V2HorizontalPodAutoscalerStatus),
});
export interface V2HorizontalPodAutoscaler extends Schema.Schema.Type<typeof V2HorizontalPodAutoscaler> {}

export const V1PodFailurePolicyOnExitCodesRequirement = Schema.Struct({
  containerName: Schema.optionalKey(Schema.String),
  operator: Schema.String,
  values: Schema.Array(Schema.Number),
});
export interface V1PodFailurePolicyOnExitCodesRequirement extends Schema.Schema.Type<typeof V1PodFailurePolicyOnExitCodesRequirement> {}

export const V1PodFailurePolicyOnPodConditionsPattern = Schema.Struct({
  status: Schema.optionalKey(Schema.String),
  type: Schema.String,
});
export interface V1PodFailurePolicyOnPodConditionsPattern extends Schema.Schema.Type<typeof V1PodFailurePolicyOnPodConditionsPattern> {}

export const V1PodFailurePolicyRule = Schema.Struct({
  action: Schema.String,
  onExitCodes: Schema.optionalKey(V1PodFailurePolicyOnExitCodesRequirement),
  onPodConditions: Schema.optionalKey(Schema.Array(V1PodFailurePolicyOnPodConditionsPattern)),
});
export interface V1PodFailurePolicyRule extends Schema.Schema.Type<typeof V1PodFailurePolicyRule> {}

export const V1PodFailurePolicy = Schema.Struct({
  rules: Schema.Array(V1PodFailurePolicyRule),
});
export interface V1PodFailurePolicy extends Schema.Schema.Type<typeof V1PodFailurePolicy> {}

export const V1alpha3WorkloadPodGroupAllDisruptionMode = Schema.Record(Schema.String, Schema.Json);
export type V1alpha3WorkloadPodGroupAllDisruptionMode = typeof V1alpha3WorkloadPodGroupAllDisruptionMode.Type;

export const V1alpha3WorkloadPodGroupSingleDisruptionMode = Schema.Record(Schema.String, Schema.Json);
export type V1alpha3WorkloadPodGroupSingleDisruptionMode = typeof V1alpha3WorkloadPodGroupSingleDisruptionMode.Type;

export const V1alpha3WorkloadPodGroupDisruptionMode = Schema.Struct({
  all: Schema.optionalKey(V1alpha3WorkloadPodGroupAllDisruptionMode),
  single: Schema.optionalKey(V1alpha3WorkloadPodGroupSingleDisruptionMode),
});
export interface V1alpha3WorkloadPodGroupDisruptionMode extends Schema.Schema.Type<typeof V1alpha3WorkloadPodGroupDisruptionMode> {}

export const V1alpha3WorkloadPodGroupResourceClaim = Schema.Struct({
  name: Schema.String,
  resourceClaimName: Schema.optionalKey(Schema.String),
  resourceClaimTemplateName: Schema.optionalKey(Schema.String),
});
export interface V1alpha3WorkloadPodGroupResourceClaim extends Schema.Schema.Type<typeof V1alpha3WorkloadPodGroupResourceClaim> {}

export const V1alpha3TopologyConstraint = Schema.Struct({
  key: Schema.String,
});
export interface V1alpha3TopologyConstraint extends Schema.Schema.Type<typeof V1alpha3TopologyConstraint> {}

export const V1alpha3WorkloadPodGroupSchedulingConstraints = Schema.Struct({
  topology: Schema.optionalKey(Schema.Array(V1alpha3TopologyConstraint)),
});
export interface V1alpha3WorkloadPodGroupSchedulingConstraints extends Schema.Schema.Type<typeof V1alpha3WorkloadPodGroupSchedulingConstraints> {}

export const V1alpha3WorkloadPodGroupBasicSchedulingPolicy = Schema.Record(Schema.String, Schema.Json);
export type V1alpha3WorkloadPodGroupBasicSchedulingPolicy = typeof V1alpha3WorkloadPodGroupBasicSchedulingPolicy.Type;

export const V1alpha3WorkloadPodGroupGangSchedulingPolicy = Schema.Struct({
  minCount: Schema.optionalKey(Schema.Number),
});
export interface V1alpha3WorkloadPodGroupGangSchedulingPolicy extends Schema.Schema.Type<typeof V1alpha3WorkloadPodGroupGangSchedulingPolicy> {}

export const V1alpha3WorkloadPodGroupSchedulingPolicy = Schema.Struct({
  basic: Schema.optionalKey(V1alpha3WorkloadPodGroupBasicSchedulingPolicy),
  gang: Schema.optionalKey(V1alpha3WorkloadPodGroupGangSchedulingPolicy),
});
export interface V1alpha3WorkloadPodGroupSchedulingPolicy extends Schema.Schema.Type<typeof V1alpha3WorkloadPodGroupSchedulingPolicy> {}

export const V1JobSchedulingConfiguration = Schema.Struct({
  disruptionMode: Schema.optionalKey(V1alpha3WorkloadPodGroupDisruptionMode),
  resourceClaims: Schema.optionalKey(Schema.Array(V1alpha3WorkloadPodGroupResourceClaim)),
  schedulingConstraints: Schema.optionalKey(V1alpha3WorkloadPodGroupSchedulingConstraints),
  schedulingPolicy: Schema.optionalKey(V1alpha3WorkloadPodGroupSchedulingPolicy),
});
export interface V1JobSchedulingConfiguration extends Schema.Schema.Type<typeof V1JobSchedulingConfiguration> {}

export const V1SuccessPolicyRule = Schema.Struct({
  succeededCount: Schema.optionalKey(Schema.Number),
  succeededIndexes: Schema.optionalKey(Schema.String),
});
export interface V1SuccessPolicyRule extends Schema.Schema.Type<typeof V1SuccessPolicyRule> {}

export const V1SuccessPolicy = Schema.Struct({
  rules: Schema.Array(V1SuccessPolicyRule),
});
export interface V1SuccessPolicy extends Schema.Schema.Type<typeof V1SuccessPolicy> {}

export const V1JobSpec = Schema.Struct({
  activeDeadlineSeconds: Schema.optionalKey(Schema.Number),
  backoffLimit: Schema.optionalKey(Schema.Number),
  backoffLimitPerIndex: Schema.optionalKey(Schema.Number),
  completionMode: Schema.optionalKey(Schema.String),
  completions: Schema.optionalKey(Schema.Number),
  managedBy: Schema.optionalKey(Schema.String),
  manualSelector: Schema.optionalKey(Schema.Boolean),
  maxFailedIndexes: Schema.optionalKey(Schema.Number),
  parallelism: Schema.optionalKey(Schema.Number),
  podFailurePolicy: Schema.optionalKey(V1PodFailurePolicy),
  podReplacementPolicy: Schema.optionalKey(Schema.String),
  scheduling: Schema.optionalKey(V1JobSchedulingConfiguration),
  selector: Schema.optionalKey(V1LabelSelector),
  successPolicy: Schema.optionalKey(V1SuccessPolicy),
  suspend: Schema.optionalKey(Schema.Boolean),
  template: V1PodTemplateSpec,
  ttlSecondsAfterFinished: Schema.optionalKey(Schema.Number),
});
export interface V1JobSpec extends Schema.Schema.Type<typeof V1JobSpec> {}

export const V1JobTemplateSpec = Schema.Struct({
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1JobSpec),
});
export interface V1JobTemplateSpec extends Schema.Schema.Type<typeof V1JobTemplateSpec> {}

export const V1CronJobSpec = Schema.Struct({
  concurrencyPolicy: Schema.optionalKey(Schema.String),
  failedJobsHistoryLimit: Schema.optionalKey(Schema.Number),
  jobTemplate: V1JobTemplateSpec,
  schedule: Schema.String,
  startingDeadlineSeconds: Schema.optionalKey(Schema.Number),
  successfulJobsHistoryLimit: Schema.optionalKey(Schema.Number),
  suspend: Schema.optionalKey(Schema.Boolean),
  timeZone: Schema.optionalKey(Schema.String),
});
export interface V1CronJobSpec extends Schema.Schema.Type<typeof V1CronJobSpec> {}

export const V1ObjectReference = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  fieldPath: Schema.optionalKey(Schema.String),
  kind: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  resourceVersion: Schema.optionalKey(Schema.String),
  uid: Schema.optionalKey(Schema.String),
});
export interface V1ObjectReference extends Schema.Schema.Type<typeof V1ObjectReference> {}

export const V1CronJobStatus = Schema.Struct({
  active: Schema.optionalKey(Schema.Array(V1ObjectReference)),
  lastScheduleTime: Schema.optionalKey(V1Time),
  lastSuccessfulTime: Schema.optionalKey(V1Time),
});
export interface V1CronJobStatus extends Schema.Schema.Type<typeof V1CronJobStatus> {}

export const V1CronJob = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("batch/v1")),
  kind: Schema.optionalKey(Schema.Literal("CronJob")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1CronJobSpec,
  status: Schema.optionalKey(V1CronJobStatus),
});
export interface V1CronJob extends Schema.Schema.Type<typeof V1CronJob> {}

export const V1JobCondition = Schema.Struct({
  lastProbeTime: Schema.optionalKey(V1Time),
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1JobCondition extends Schema.Schema.Type<typeof V1JobCondition> {}

export const V1UncountedTerminatedPods = Schema.Struct({
  failed: Schema.optionalKey(Schema.Array(Schema.String)),
  succeeded: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1UncountedTerminatedPods extends Schema.Schema.Type<typeof V1UncountedTerminatedPods> {}

export const V1JobStatus = Schema.Struct({
  active: Schema.optionalKey(Schema.Number),
  completedIndexes: Schema.optionalKey(Schema.String),
  completionTime: Schema.optionalKey(V1Time),
  conditions: Schema.optionalKey(Schema.Array(V1JobCondition)),
  failed: Schema.optionalKey(Schema.Number),
  failedIndexes: Schema.optionalKey(Schema.String),
  ready: Schema.optionalKey(Schema.Number),
  startTime: Schema.optionalKey(V1Time),
  succeeded: Schema.optionalKey(Schema.Number),
  terminating: Schema.optionalKey(Schema.Number),
  uncountedTerminatedPods: Schema.optionalKey(V1UncountedTerminatedPods),
});
export interface V1JobStatus extends Schema.Schema.Type<typeof V1JobStatus> {}

export const V1Job = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("batch/v1")),
  kind: Schema.optionalKey(Schema.Literal("Job")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1JobSpec),
  status: Schema.optionalKey(V1JobStatus),
});
export interface V1Job extends Schema.Schema.Type<typeof V1Job> {}

export const V1MicroTime = Schema.String;
export type V1MicroTime = typeof V1MicroTime.Type;

export const V1LeaseSpec = Schema.Struct({
  acquireTime: Schema.optionalKey(V1MicroTime),
  holderIdentity: Schema.optionalKey(Schema.String),
  leaseDurationSeconds: Schema.optionalKey(Schema.Number),
  leaseTransitions: Schema.optionalKey(Schema.Number),
  preferredHolder: Schema.optionalKey(Schema.String),
  renewTime: Schema.optionalKey(V1MicroTime),
  strategy: Schema.optionalKey(Schema.String),
});
export interface V1LeaseSpec extends Schema.Schema.Type<typeof V1LeaseSpec> {}

export const V1Lease = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("coordination.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("Lease")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1LeaseSpec),
});
export interface V1Lease extends Schema.Schema.Type<typeof V1Lease> {}

export const V1AttachedVolume = Schema.Struct({
  devicePath: Schema.String,
  name: Schema.String,
});
export interface V1AttachedVolume extends Schema.Schema.Type<typeof V1AttachedVolume> {}

export const V1AzureFilePersistentVolumeSource = Schema.Struct({
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretName: Schema.String,
  secretNamespace: Schema.optionalKey(Schema.String),
  shareName: Schema.String,
});
export interface V1AzureFilePersistentVolumeSource extends Schema.Schema.Type<typeof V1AzureFilePersistentVolumeSource> {}

export const V1SecretReference = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
});
export interface V1SecretReference extends Schema.Schema.Type<typeof V1SecretReference> {}

export const V1CSIPersistentVolumeSource = Schema.Struct({
  controllerExpandSecretRef: Schema.optionalKey(V1SecretReference),
  controllerPublishSecretRef: Schema.optionalKey(V1SecretReference),
  driver: Schema.String,
  fsType: Schema.optionalKey(Schema.String),
  nodeExpandSecretRef: Schema.optionalKey(V1SecretReference),
  nodePublishSecretRef: Schema.optionalKey(V1SecretReference),
  nodeStageSecretRef: Schema.optionalKey(V1SecretReference),
  readOnly: Schema.optionalKey(Schema.Boolean),
  volumeAttributes: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  volumeHandle: Schema.String,
});
export interface V1CSIPersistentVolumeSource extends Schema.Schema.Type<typeof V1CSIPersistentVolumeSource> {}

export const V1CephFSPersistentVolumeSource = Schema.Struct({
  monitors: Schema.Array(Schema.String),
  path: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretFile: Schema.optionalKey(Schema.String),
  secretRef: Schema.optionalKey(V1SecretReference),
  user: Schema.optionalKey(Schema.String),
});
export interface V1CephFSPersistentVolumeSource extends Schema.Schema.Type<typeof V1CephFSPersistentVolumeSource> {}

export const V1CinderPersistentVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1SecretReference),
  volumeID: Schema.String,
});
export interface V1CinderPersistentVolumeSource extends Schema.Schema.Type<typeof V1CinderPersistentVolumeSource> {}

export const V1ClientIPConfig = Schema.Struct({
  timeoutSeconds: Schema.optionalKey(Schema.Number),
});
export interface V1ClientIPConfig extends Schema.Schema.Type<typeof V1ClientIPConfig> {}

export const V1ConfigMap = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  binaryData: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  data: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  immutable: Schema.optionalKey(Schema.Boolean),
  kind: Schema.optionalKey(Schema.Literal("ConfigMap")),
  metadata: Schema.optionalKey(V1ObjectMeta),
});
export interface V1ConfigMap extends Schema.Schema.Type<typeof V1ConfigMap> {}

export const V1ConfigMapNodeConfigSource = Schema.Struct({
  kubeletConfigKey: Schema.String,
  name: Schema.String,
  namespace: Schema.String,
  resourceVersion: Schema.optionalKey(Schema.String),
  uid: Schema.optionalKey(Schema.String),
});
export interface V1ConfigMapNodeConfigSource extends Schema.Schema.Type<typeof V1ConfigMapNodeConfigSource> {}

export const V1ContainerExtendedResourceRequest = Schema.Struct({
  containerName: Schema.String,
  requestName: Schema.String,
  resourceName: Schema.String,
});
export interface V1ContainerExtendedResourceRequest extends Schema.Schema.Type<typeof V1ContainerExtendedResourceRequest> {}

export const V1ContainerImage = Schema.Struct({
  names: Schema.optionalKey(Schema.Array(Schema.String)),
  sizeBytes: Schema.optionalKey(Schema.Number),
});
export interface V1ContainerImage extends Schema.Schema.Type<typeof V1ContainerImage> {}

export const V1ContainerStateRunning = Schema.Struct({
  startedAt: Schema.optionalKey(V1Time),
});
export interface V1ContainerStateRunning extends Schema.Schema.Type<typeof V1ContainerStateRunning> {}

export const V1ContainerStateTerminated = Schema.Struct({
  containerID: Schema.optionalKey(Schema.String),
  exitCode: Schema.Number,
  finishedAt: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  signal: Schema.optionalKey(Schema.Number),
  startedAt: Schema.optionalKey(V1Time),
});
export interface V1ContainerStateTerminated extends Schema.Schema.Type<typeof V1ContainerStateTerminated> {}

export const V1ContainerStateWaiting = Schema.Struct({
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
});
export interface V1ContainerStateWaiting extends Schema.Schema.Type<typeof V1ContainerStateWaiting> {}

export const V1ContainerState = Schema.Struct({
  running: Schema.optionalKey(V1ContainerStateRunning),
  terminated: Schema.optionalKey(V1ContainerStateTerminated),
  waiting: Schema.optionalKey(V1ContainerStateWaiting),
});
export interface V1ContainerState extends Schema.Schema.Type<typeof V1ContainerState> {}

export const V1ResourceHealth = Schema.Struct({
  health: Schema.optionalKey(Schema.String),
  message: Schema.optionalKey(Schema.String),
  resourceID: Schema.String,
});
export interface V1ResourceHealth extends Schema.Schema.Type<typeof V1ResourceHealth> {}

export const V1ResourceStatus = Schema.Struct({
  name: Schema.String,
  resources: Schema.optionalKey(Schema.Array(V1ResourceHealth)),
});
export interface V1ResourceStatus extends Schema.Schema.Type<typeof V1ResourceStatus> {}

export const V1LinuxContainerUser = Schema.Struct({
  gid: Schema.Number,
  supplementalGroups: Schema.optionalKey(Schema.Array(Schema.Number)),
  uid: Schema.Number,
});
export interface V1LinuxContainerUser extends Schema.Schema.Type<typeof V1LinuxContainerUser> {}

export const V1ContainerUser = Schema.Struct({
  linux: Schema.optionalKey(V1LinuxContainerUser),
});
export interface V1ContainerUser extends Schema.Schema.Type<typeof V1ContainerUser> {}

export const V1ImageVolumeStatus = Schema.Struct({
  imageRef: Schema.String,
});
export interface V1ImageVolumeStatus extends Schema.Schema.Type<typeof V1ImageVolumeStatus> {}

export const V1VolumeStatus = Schema.Struct({
  image: Schema.optionalKey(V1ImageVolumeStatus),
});
export interface V1VolumeStatus extends Schema.Schema.Type<typeof V1VolumeStatus> {}

export const V1VolumeMountStatus = Schema.Struct({
  mountPath: Schema.String,
  name: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
  recursiveReadOnly: Schema.optionalKey(Schema.String),
  volumeStatus: Schema.optionalKey(V1VolumeStatus),
});
export interface V1VolumeMountStatus extends Schema.Schema.Type<typeof V1VolumeMountStatus> {}

export const V1ContainerStatus = Schema.Struct({
  allocatedResources: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  allocatedResourcesStatus: Schema.optionalKey(Schema.Array(V1ResourceStatus)),
  containerID: Schema.optionalKey(Schema.String),
  image: Schema.String,
  imageID: Schema.String,
  lastState: Schema.optionalKey(V1ContainerState),
  name: Schema.String,
  ready: Schema.Boolean,
  resources: Schema.optionalKey(V1ResourceRequirements),
  restartCount: Schema.Number,
  started: Schema.optionalKey(Schema.Boolean),
  state: Schema.optionalKey(V1ContainerState),
  stopSignal: Schema.optionalKey(Schema.String),
  user: Schema.optionalKey(V1ContainerUser),
  volumeMounts: Schema.optionalKey(Schema.Array(V1VolumeMountStatus)),
});
export interface V1ContainerStatus extends Schema.Schema.Type<typeof V1ContainerStatus> {}

export const V1DaemonEndpoint = Schema.Struct({
  Port: Schema.Number,
});
export interface V1DaemonEndpoint extends Schema.Schema.Type<typeof V1DaemonEndpoint> {}

export const V1EventSeries = Schema.Struct({
  count: Schema.optionalKey(Schema.Number),
  lastObservedTime: Schema.optionalKey(V1MicroTime),
});
export interface V1EventSeries extends Schema.Schema.Type<typeof V1EventSeries> {}

export const V1EventSource = Schema.Struct({
  component: Schema.optionalKey(Schema.String),
  host: Schema.optionalKey(Schema.String),
});
export interface V1EventSource extends Schema.Schema.Type<typeof V1EventSource> {}

export const V1Event = Schema.Struct({
  action: Schema.optionalKey(Schema.String),
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  count: Schema.optionalKey(Schema.Number),
  eventTime: Schema.optionalKey(V1MicroTime),
  firstTimestamp: Schema.optionalKey(V1Time),
  involvedObject: V1ObjectReference,
  kind: Schema.optionalKey(Schema.Literal("Event")),
  lastTimestamp: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  metadata: V1ObjectMeta,
  reason: Schema.optionalKey(Schema.String),
  related: Schema.optionalKey(V1ObjectReference),
  reportingComponent: Schema.optionalKey(Schema.String),
  reportingInstance: Schema.optionalKey(Schema.String),
  series: Schema.optionalKey(V1EventSeries),
  source: Schema.optionalKey(V1EventSource),
  type: Schema.optionalKey(Schema.String),
});
export interface V1Event extends Schema.Schema.Type<typeof V1Event> {}

export const V1FlexPersistentVolumeSource = Schema.Struct({
  driver: Schema.String,
  fsType: Schema.optionalKey(Schema.String),
  options: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1SecretReference),
});
export interface V1FlexPersistentVolumeSource extends Schema.Schema.Type<typeof V1FlexPersistentVolumeSource> {}

export const V1GlusterfsPersistentVolumeSource = Schema.Struct({
  endpoints: Schema.String,
  endpointsNamespace: Schema.optionalKey(Schema.String),
  path: Schema.String,
  readOnly: Schema.optionalKey(Schema.Boolean),
});
export interface V1GlusterfsPersistentVolumeSource extends Schema.Schema.Type<typeof V1GlusterfsPersistentVolumeSource> {}

export const V1HostIP = Schema.Struct({
  ip: Schema.String,
});
export interface V1HostIP extends Schema.Schema.Type<typeof V1HostIP> {}

export const V1ISCSIPersistentVolumeSource = Schema.Struct({
  chapAuthDiscovery: Schema.optionalKey(Schema.Boolean),
  chapAuthSession: Schema.optionalKey(Schema.Boolean),
  fsType: Schema.optionalKey(Schema.String),
  initiatorName: Schema.optionalKey(Schema.String),
  iqn: Schema.String,
  iscsiInterface: Schema.optionalKey(Schema.String),
  lun: Schema.Number,
  portals: Schema.optionalKey(Schema.Array(Schema.String)),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1SecretReference),
  targetPortal: Schema.String,
});
export interface V1ISCSIPersistentVolumeSource extends Schema.Schema.Type<typeof V1ISCSIPersistentVolumeSource> {}

export const V1PortStatus = Schema.Struct({
  error: Schema.optionalKey(Schema.String),
  port: Schema.Number,
  protocol: Schema.String,
});
export interface V1PortStatus extends Schema.Schema.Type<typeof V1PortStatus> {}

export const V1LoadBalancerIngress = Schema.Struct({
  hostname: Schema.optionalKey(Schema.String),
  ip: Schema.optionalKey(Schema.String),
  ipMode: Schema.optionalKey(Schema.String),
  ports: Schema.optionalKey(Schema.Array(V1PortStatus)),
});
export interface V1LoadBalancerIngress extends Schema.Schema.Type<typeof V1LoadBalancerIngress> {}

export const V1LoadBalancerStatus = Schema.Struct({
  ingress: Schema.optionalKey(Schema.Array(V1LoadBalancerIngress)),
});
export interface V1LoadBalancerStatus extends Schema.Schema.Type<typeof V1LoadBalancerStatus> {}

export const V1LocalVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  path: Schema.String,
});
export interface V1LocalVolumeSource extends Schema.Schema.Type<typeof V1LocalVolumeSource> {}

export const V1NamespaceSpec = Schema.Struct({
  finalizers: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1NamespaceSpec extends Schema.Schema.Type<typeof V1NamespaceSpec> {}

export const V1NamespaceCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1NamespaceCondition extends Schema.Schema.Type<typeof V1NamespaceCondition> {}

export const V1NamespaceStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V1NamespaceCondition)),
  phase: Schema.optionalKey(Schema.String),
});
export interface V1NamespaceStatus extends Schema.Schema.Type<typeof V1NamespaceStatus> {}

export const V1Namespace = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("Namespace")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1NamespaceSpec),
  status: Schema.optionalKey(V1NamespaceStatus),
});
export interface V1Namespace extends Schema.Schema.Type<typeof V1Namespace> {}

export const V1NodeConfigSource = Schema.Struct({
  configMap: Schema.optionalKey(V1ConfigMapNodeConfigSource),
});
export interface V1NodeConfigSource extends Schema.Schema.Type<typeof V1NodeConfigSource> {}

export const V1NodePodPreemptionPolicy = Schema.Struct({
  disableResizePreemption: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1NodePodPreemptionPolicy extends Schema.Schema.Type<typeof V1NodePodPreemptionPolicy> {}

export const V1Taint = Schema.Struct({
  effect: Schema.String,
  key: Schema.String,
  timeAdded: Schema.optionalKey(V1Time),
  value: Schema.optionalKey(Schema.String),
});
export interface V1Taint extends Schema.Schema.Type<typeof V1Taint> {}

export const V1NodeSpec = Schema.Struct({
  configSource: Schema.optionalKey(V1NodeConfigSource),
  externalID: Schema.optionalKey(Schema.String),
  podCIDR: Schema.optionalKey(Schema.String),
  podCIDRs: Schema.optionalKey(Schema.Array(Schema.String)),
  podPreemptionPolicy: Schema.optionalKey(V1NodePodPreemptionPolicy),
  providerID: Schema.optionalKey(Schema.String),
  taints: Schema.optionalKey(Schema.Array(V1Taint)),
  unschedulable: Schema.optionalKey(Schema.Boolean),
});
export interface V1NodeSpec extends Schema.Schema.Type<typeof V1NodeSpec> {}

export const V1NodeAddress = Schema.Struct({
  address: Schema.String,
  type: Schema.String,
});
export interface V1NodeAddress extends Schema.Schema.Type<typeof V1NodeAddress> {}

export const V1NodeCondition = Schema.Struct({
  lastHeartbeatTime: Schema.optionalKey(V1Time),
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1NodeCondition extends Schema.Schema.Type<typeof V1NodeCondition> {}

export const V1NodeConfigStatus = Schema.Struct({
  active: Schema.optionalKey(V1NodeConfigSource),
  assigned: Schema.optionalKey(V1NodeConfigSource),
  error: Schema.optionalKey(Schema.String),
  lastKnownGood: Schema.optionalKey(V1NodeConfigSource),
});
export interface V1NodeConfigStatus extends Schema.Schema.Type<typeof V1NodeConfigStatus> {}

export const V1NodeDaemonEndpoints = Schema.Struct({
  kubeletEndpoint: Schema.optionalKey(V1DaemonEndpoint),
});
export interface V1NodeDaemonEndpoints extends Schema.Schema.Type<typeof V1NodeDaemonEndpoints> {}

export const V1NodeFeatures = Schema.Struct({
  supplementalGroupsPolicy: Schema.optionalKey(Schema.Boolean),
});
export interface V1NodeFeatures extends Schema.Schema.Type<typeof V1NodeFeatures> {}

export const V1NodeSwapStatus = Schema.Struct({
  capacity: Schema.optionalKey(Schema.Number),
});
export interface V1NodeSwapStatus extends Schema.Schema.Type<typeof V1NodeSwapStatus> {}

export const V1NodeSystemInfo = Schema.Struct({
  architecture: Schema.String,
  bootID: Schema.String,
  containerRuntimeVersion: Schema.String,
  kernelVersion: Schema.String,
  kubeProxyVersion: Schema.String,
  kubeletVersion: Schema.String,
  machineID: Schema.String,
  operatingSystem: Schema.String,
  osImage: Schema.String,
  runningInUserNamespace: Schema.optionalKey(Schema.Boolean),
  swap: Schema.optionalKey(V1NodeSwapStatus),
  systemUUID: Schema.String,
});
export interface V1NodeSystemInfo extends Schema.Schema.Type<typeof V1NodeSystemInfo> {}

export const V1NodeRuntimeHandlerFeatures = Schema.Struct({
  recursiveReadOnlyMounts: Schema.optionalKey(Schema.Boolean),
  userNamespaces: Schema.optionalKey(Schema.Boolean),
});
export interface V1NodeRuntimeHandlerFeatures extends Schema.Schema.Type<typeof V1NodeRuntimeHandlerFeatures> {}

export const V1NodeRuntimeHandler = Schema.Struct({
  features: Schema.optionalKey(V1NodeRuntimeHandlerFeatures),
  name: Schema.optionalKey(Schema.String),
});
export interface V1NodeRuntimeHandler extends Schema.Schema.Type<typeof V1NodeRuntimeHandler> {}

export const V1NodeStatus = Schema.Struct({
  addresses: Schema.optionalKey(Schema.Array(V1NodeAddress)),
  allocatable: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  capacity: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  conditions: Schema.optionalKey(Schema.Array(V1NodeCondition)),
  config: Schema.optionalKey(V1NodeConfigStatus),
  daemonEndpoints: Schema.optionalKey(V1NodeDaemonEndpoints),
  declaredFeatures: Schema.optionalKey(Schema.Array(Schema.String)),
  features: Schema.optionalKey(V1NodeFeatures),
  images: Schema.optionalKey(Schema.Array(V1ContainerImage)),
  nodeInfo: Schema.optionalKey(V1NodeSystemInfo),
  phase: Schema.optionalKey(Schema.String),
  runtimeHandlers: Schema.optionalKey(Schema.Array(V1NodeRuntimeHandler)),
  volumesAttached: Schema.optionalKey(Schema.Array(V1AttachedVolume)),
  volumesInUse: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1NodeStatus extends Schema.Schema.Type<typeof V1NodeStatus> {}

export const V1Node = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("Node")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1NodeSpec),
  status: Schema.optionalKey(V1NodeStatus),
});
export interface V1Node extends Schema.Schema.Type<typeof V1Node> {}

export const V1NodeAllocatableMappedResources = Schema.Struct({
  name: Schema.String,
  quantity: Quantity,
});
export interface V1NodeAllocatableMappedResources extends Schema.Schema.Type<typeof V1NodeAllocatableMappedResources> {}

export const V1NodeAllocatableOverheadResources = Schema.Struct({
  name: Schema.String,
  perContainer: Schema.optionalKey(Quantity),
  perPod: Schema.optionalKey(Quantity),
});
export interface V1NodeAllocatableOverheadResources extends Schema.Schema.Type<typeof V1NodeAllocatableOverheadResources> {}

export const V1NodeAllocatableResourceClaimStatus = Schema.Struct({
  containers: Schema.optionalKey(Schema.Array(Schema.String)),
  mapping: Schema.optionalKey(Schema.Array(V1NodeAllocatableMappedResources)),
  overhead: Schema.optionalKey(Schema.Array(V1NodeAllocatableOverheadResources)),
  resourceClaimName: Schema.String,
});
export interface V1NodeAllocatableResourceClaimStatus extends Schema.Schema.Type<typeof V1NodeAllocatableResourceClaimStatus> {}

export const V1VolumeNodeAffinity = Schema.Struct({
  required: Schema.optionalKey(V1NodeSelector),
});
export interface V1VolumeNodeAffinity extends Schema.Schema.Type<typeof V1VolumeNodeAffinity> {}

export const V1RBDPersistentVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  image: Schema.String,
  keyring: Schema.optionalKey(Schema.String),
  monitors: Schema.Array(Schema.String),
  pool: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1SecretReference),
  user: Schema.optionalKey(Schema.String),
});
export interface V1RBDPersistentVolumeSource extends Schema.Schema.Type<typeof V1RBDPersistentVolumeSource> {}

export const V1ScaleIOPersistentVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  gateway: Schema.String,
  protectionDomain: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: V1SecretReference,
  sslEnabled: Schema.optionalKey(Schema.Boolean),
  storageMode: Schema.optionalKey(Schema.String),
  storagePool: Schema.optionalKey(Schema.String),
  system: Schema.String,
  volumeName: Schema.optionalKey(Schema.String),
});
export interface V1ScaleIOPersistentVolumeSource extends Schema.Schema.Type<typeof V1ScaleIOPersistentVolumeSource> {}

export const V1StorageOSPersistentVolumeSource = Schema.Struct({
  fsType: Schema.optionalKey(Schema.String),
  readOnly: Schema.optionalKey(Schema.Boolean),
  secretRef: Schema.optionalKey(V1ObjectReference),
  volumeName: Schema.optionalKey(Schema.String),
  volumeNamespace: Schema.optionalKey(Schema.String),
});
export interface V1StorageOSPersistentVolumeSource extends Schema.Schema.Type<typeof V1StorageOSPersistentVolumeSource> {}

export const V1PersistentVolumeSpec = Schema.Struct({
  accessModes: Schema.optionalKey(Schema.Array(Schema.String)),
  awsElasticBlockStore: Schema.optionalKey(V1AWSElasticBlockStoreVolumeSource),
  azureDisk: Schema.optionalKey(V1AzureDiskVolumeSource),
  azureFile: Schema.optionalKey(V1AzureFilePersistentVolumeSource),
  capacity: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  cephfs: Schema.optionalKey(V1CephFSPersistentVolumeSource),
  cinder: Schema.optionalKey(V1CinderPersistentVolumeSource),
  claimRef: Schema.optionalKey(V1ObjectReference),
  csi: Schema.optionalKey(V1CSIPersistentVolumeSource),
  fc: Schema.optionalKey(V1FCVolumeSource),
  flexVolume: Schema.optionalKey(V1FlexPersistentVolumeSource),
  flocker: Schema.optionalKey(V1FlockerVolumeSource),
  gcePersistentDisk: Schema.optionalKey(V1GCEPersistentDiskVolumeSource),
  glusterfs: Schema.optionalKey(V1GlusterfsPersistentVolumeSource),
  hostPath: Schema.optionalKey(V1HostPathVolumeSource),
  iscsi: Schema.optionalKey(V1ISCSIPersistentVolumeSource),
  local: Schema.optionalKey(V1LocalVolumeSource),
  mountOptions: Schema.optionalKey(Schema.Array(Schema.String)),
  nfs: Schema.optionalKey(V1NFSVolumeSource),
  nodeAffinity: Schema.optionalKey(V1VolumeNodeAffinity),
  persistentVolumeReclaimPolicy: Schema.optionalKey(Schema.String),
  photonPersistentDisk: Schema.optionalKey(V1PhotonPersistentDiskVolumeSource),
  portworxVolume: Schema.optionalKey(V1PortworxVolumeSource),
  quobyte: Schema.optionalKey(V1QuobyteVolumeSource),
  rbd: Schema.optionalKey(V1RBDPersistentVolumeSource),
  scaleIO: Schema.optionalKey(V1ScaleIOPersistentVolumeSource),
  storageClassName: Schema.optionalKey(Schema.String),
  storageos: Schema.optionalKey(V1StorageOSPersistentVolumeSource),
  volumeAttributesClassName: Schema.optionalKey(Schema.String),
  volumeMode: Schema.optionalKey(Schema.String),
  vsphereVolume: Schema.optionalKey(V1VsphereVirtualDiskVolumeSource),
});
export interface V1PersistentVolumeSpec extends Schema.Schema.Type<typeof V1PersistentVolumeSpec> {}

export const V1PersistentVolumeStatus = Schema.Struct({
  lastPhaseTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  phase: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
});
export interface V1PersistentVolumeStatus extends Schema.Schema.Type<typeof V1PersistentVolumeStatus> {}

export const V1PersistentVolume = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("PersistentVolume")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1PersistentVolumeSpec),
  status: Schema.optionalKey(V1PersistentVolumeStatus),
});
export interface V1PersistentVolume extends Schema.Schema.Type<typeof V1PersistentVolume> {}

export const V1PodCondition = Schema.Struct({
  lastProbeTime: Schema.optionalKey(V1Time),
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  observedGeneration: Schema.optionalKey(Schema.Number),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1PodCondition extends Schema.Schema.Type<typeof V1PodCondition> {}

export const V1PodExtendedResourceClaimStatus = Schema.Struct({
  requestMappings: Schema.Array(V1ContainerExtendedResourceRequest),
  resourceClaimName: Schema.String,
});
export interface V1PodExtendedResourceClaimStatus extends Schema.Schema.Type<typeof V1PodExtendedResourceClaimStatus> {}

export const V1PodIP = Schema.Struct({
  ip: Schema.String,
});
export interface V1PodIP extends Schema.Schema.Type<typeof V1PodIP> {}

export const V1PodResourceClaimStatus = Schema.Struct({
  name: Schema.String,
  resourceClaimName: Schema.optionalKey(Schema.String),
});
export interface V1PodResourceClaimStatus extends Schema.Schema.Type<typeof V1PodResourceClaimStatus> {}

export const V1PodVolumeHealth = Schema.Struct({
  healthConditions: Schema.optionalKey(Schema.Array(V1VolumeHealthCondition)),
  lastTransitionTime: Schema.optionalKey(V1Time),
  name: Schema.String,
});
export interface V1PodVolumeHealth extends Schema.Schema.Type<typeof V1PodVolumeHealth> {}

export const V1PodStatus = Schema.Struct({
  allocatedResources: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
  conditions: Schema.optionalKey(Schema.Array(V1PodCondition)),
  containerStatuses: Schema.optionalKey(Schema.Array(V1ContainerStatus)),
  ephemeralContainerStatuses: Schema.optionalKey(Schema.Array(V1ContainerStatus)),
  extendedResourceClaimStatus: Schema.optionalKey(V1PodExtendedResourceClaimStatus),
  hostIP: Schema.optionalKey(Schema.String),
  hostIPs: Schema.optionalKey(Schema.Array(V1HostIP)),
  initContainerStatuses: Schema.optionalKey(Schema.Array(V1ContainerStatus)),
  message: Schema.optionalKey(Schema.String),
  nodeAllocatableResourceClaimStatuses: Schema.optionalKey(Schema.Array(V1NodeAllocatableResourceClaimStatus)),
  nominatedNodeName: Schema.optionalKey(Schema.String),
  observedGeneration: Schema.optionalKey(Schema.Number),
  phase: Schema.optionalKey(Schema.String),
  podIP: Schema.optionalKey(Schema.String),
  podIPs: Schema.optionalKey(Schema.Array(V1PodIP)),
  qosClass: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  resize: Schema.optionalKey(Schema.String),
  resourceClaimStatuses: Schema.optionalKey(Schema.Array(V1PodResourceClaimStatus)),
  resources: Schema.optionalKey(V1ResourceRequirements),
  startTime: Schema.optionalKey(V1Time),
  volumeHealth: Schema.optionalKey(Schema.Array(V1PodVolumeHealth)),
});
export interface V1PodStatus extends Schema.Schema.Type<typeof V1PodStatus> {}

export const V1Pod = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("Pod")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1PodSpec),
  status: Schema.optionalKey(V1PodStatus),
});
export interface V1Pod extends Schema.Schema.Type<typeof V1Pod> {}

export const V1Secret = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  data: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  immutable: Schema.optionalKey(Schema.Boolean),
  kind: Schema.optionalKey(Schema.Literal("Secret")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  stringData: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  type: Schema.optionalKey(Schema.String),
});
export interface V1Secret extends Schema.Schema.Type<typeof V1Secret> {}

export const V1ServicePort = Schema.Struct({
  appProtocol: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  nodePort: Schema.optionalKey(Schema.Number),
  port: Schema.Number,
  protocol: Schema.optionalKey(Schema.String),
  targetPort: Schema.optionalKey(IntOrString),
});
export interface V1ServicePort extends Schema.Schema.Type<typeof V1ServicePort> {}

export const V1SessionAffinityConfig = Schema.Struct({
  clientIP: Schema.optionalKey(V1ClientIPConfig),
});
export interface V1SessionAffinityConfig extends Schema.Schema.Type<typeof V1SessionAffinityConfig> {}

export const V1ServiceSpec = Schema.Struct({
  allocateLoadBalancerNodePorts: Schema.optionalKey(Schema.Boolean),
  clusterIP: Schema.optionalKey(Schema.String),
  clusterIPs: Schema.optionalKey(Schema.Array(Schema.String)),
  externalIPs: Schema.optionalKey(Schema.Array(Schema.String)),
  externalName: Schema.optionalKey(Schema.String),
  externalTrafficPolicy: Schema.optionalKey(Schema.String),
  healthCheckNodePort: Schema.optionalKey(Schema.Number),
  internalTrafficPolicy: Schema.optionalKey(Schema.String),
  ipFamilies: Schema.optionalKey(Schema.Array(Schema.String)),
  ipFamilyPolicy: Schema.optionalKey(Schema.String),
  loadBalancerClass: Schema.optionalKey(Schema.String),
  loadBalancerIP: Schema.optionalKey(Schema.String),
  loadBalancerSourceRanges: Schema.optionalKey(Schema.Array(Schema.String)),
  ports: Schema.optionalKey(Schema.Array(V1ServicePort)),
  publishNotReadyAddresses: Schema.optionalKey(Schema.Boolean),
  selector: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  sessionAffinity: Schema.optionalKey(Schema.String),
  sessionAffinityConfig: Schema.optionalKey(V1SessionAffinityConfig),
  trafficDistribution: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
});
export interface V1ServiceSpec extends Schema.Schema.Type<typeof V1ServiceSpec> {}

export const V1ServiceStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V1Condition)),
  loadBalancer: Schema.optionalKey(V1LoadBalancerStatus),
});
export interface V1ServiceStatus extends Schema.Schema.Type<typeof V1ServiceStatus> {}

export const V1Service = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  kind: Schema.optionalKey(Schema.Literal("Service")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1ServiceSpec),
  status: Schema.optionalKey(V1ServiceStatus),
});
export interface V1Service extends Schema.Schema.Type<typeof V1Service> {}

export const V1ServiceAccount = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("v1")),
  automountServiceAccountToken: Schema.optionalKey(Schema.Boolean),
  imagePullSecrets: Schema.optionalKey(Schema.Array(V1LocalObjectReference)),
  kind: Schema.optionalKey(Schema.Literal("ServiceAccount")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  secrets: Schema.optionalKey(Schema.Array(V1ObjectReference)),
});
export interface V1ServiceAccount extends Schema.Schema.Type<typeof V1ServiceAccount> {}

export const V1EndpointConditions = Schema.Struct({
  ready: Schema.optionalKey(Schema.Boolean),
  serving: Schema.optionalKey(Schema.Boolean),
  terminating: Schema.optionalKey(Schema.Boolean),
});
export interface V1EndpointConditions extends Schema.Schema.Type<typeof V1EndpointConditions> {}

export const V1ForNode = Schema.Struct({
  name: Schema.String,
});
export interface V1ForNode extends Schema.Schema.Type<typeof V1ForNode> {}

export const V1ForZone = Schema.Struct({
  name: Schema.String,
});
export interface V1ForZone extends Schema.Schema.Type<typeof V1ForZone> {}

export const V1EndpointHints = Schema.Struct({
  forNodes: Schema.optionalKey(Schema.Array(V1ForNode)),
  forZones: Schema.optionalKey(Schema.Array(V1ForZone)),
});
export interface V1EndpointHints extends Schema.Schema.Type<typeof V1EndpointHints> {}

export const V1Endpoint = Schema.Struct({
  addresses: Schema.Array(Schema.String),
  conditions: Schema.optionalKey(V1EndpointConditions),
  deprecatedTopology: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  hints: Schema.optionalKey(V1EndpointHints),
  hostname: Schema.optionalKey(Schema.String),
  nodeName: Schema.optionalKey(Schema.String),
  targetRef: Schema.optionalKey(V1ObjectReference),
  zone: Schema.optionalKey(Schema.String),
});
export interface V1Endpoint extends Schema.Schema.Type<typeof V1Endpoint> {}

export const V1EndpointPort = Schema.Struct({
  appProtocol: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  port: Schema.optionalKey(Schema.Number),
  protocol: Schema.optionalKey(Schema.String),
});
export interface V1EndpointPort extends Schema.Schema.Type<typeof V1EndpointPort> {}

export const V1EndpointSlice = Schema.Struct({
  addressType: Schema.String,
  apiVersion: Schema.optionalKey(Schema.Literal("discovery.k8s.io/v1")),
  endpoints: Schema.optionalKey(Schema.Array(V1Endpoint)),
  kind: Schema.optionalKey(Schema.Literal("EndpointSlice")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  ports: Schema.optionalKey(Schema.Array(V1EndpointPort)),
});
export interface V1EndpointSlice extends Schema.Schema.Type<typeof V1EndpointSlice> {}

export const V1IPBlock = Schema.Struct({
  cidr: Schema.String,
  except: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1IPBlock extends Schema.Schema.Type<typeof V1IPBlock> {}

export const V1NetworkPolicyPort = Schema.Struct({
  endPort: Schema.optionalKey(Schema.Number),
  port: Schema.optionalKey(IntOrString),
  protocol: Schema.optionalKey(Schema.String),
});
export interface V1NetworkPolicyPort extends Schema.Schema.Type<typeof V1NetworkPolicyPort> {}

export const V1NetworkPolicyPeer = Schema.Struct({
  ipBlock: Schema.optionalKey(V1IPBlock),
  namespaceSelector: Schema.optionalKey(V1LabelSelector),
  podSelector: Schema.optionalKey(V1LabelSelector),
});
export interface V1NetworkPolicyPeer extends Schema.Schema.Type<typeof V1NetworkPolicyPeer> {}

export const V1NetworkPolicyEgressRule = Schema.Struct({
  ports: Schema.optionalKey(Schema.Array(V1NetworkPolicyPort)),
  to: Schema.optionalKey(Schema.Array(V1NetworkPolicyPeer)),
});
export interface V1NetworkPolicyEgressRule extends Schema.Schema.Type<typeof V1NetworkPolicyEgressRule> {}

export const V1NetworkPolicyIngressRule = Schema.Struct({
  from: Schema.optionalKey(Schema.Array(V1NetworkPolicyPeer)),
  ports: Schema.optionalKey(Schema.Array(V1NetworkPolicyPort)),
});
export interface V1NetworkPolicyIngressRule extends Schema.Schema.Type<typeof V1NetworkPolicyIngressRule> {}

export const V1NetworkPolicySpec = Schema.Struct({
  egress: Schema.optionalKey(Schema.Array(V1NetworkPolicyEgressRule)),
  ingress: Schema.optionalKey(Schema.Array(V1NetworkPolicyIngressRule)),
  podSelector: Schema.optionalKey(V1LabelSelector),
  policyTypes: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1NetworkPolicySpec extends Schema.Schema.Type<typeof V1NetworkPolicySpec> {}

export const V1NetworkPolicy = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("networking.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("NetworkPolicy")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1NetworkPolicySpec),
});
export interface V1NetworkPolicy extends Schema.Schema.Type<typeof V1NetworkPolicy> {}

export const V1Overhead = Schema.Struct({
  podFixed: Schema.optionalKey(Schema.Record(Schema.String, Quantity)),
});
export interface V1Overhead extends Schema.Schema.Type<typeof V1Overhead> {}

export const V1Scheduling = Schema.Struct({
  nodeSelector: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  tolerations: Schema.optionalKey(Schema.Array(V1Toleration)),
});
export interface V1Scheduling extends Schema.Schema.Type<typeof V1Scheduling> {}

export const V1RuntimeClass = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("node.k8s.io/v1")),
  handler: Schema.String,
  kind: Schema.optionalKey(Schema.Literal("RuntimeClass")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  overhead: Schema.optionalKey(V1Overhead),
  scheduling: Schema.optionalKey(V1Scheduling),
});
export interface V1RuntimeClass extends Schema.Schema.Type<typeof V1RuntimeClass> {}

export const V1PodDisruptionBudgetSpec = Schema.Struct({
  maxUnavailable: Schema.optionalKey(IntOrString),
  minAvailable: Schema.optionalKey(IntOrString),
  selector: Schema.optionalKey(V1LabelSelector),
  unhealthyPodEvictionPolicy: Schema.optionalKey(Schema.String),
});
export interface V1PodDisruptionBudgetSpec extends Schema.Schema.Type<typeof V1PodDisruptionBudgetSpec> {}

export const V1PodDisruptionBudgetStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V1Condition)),
  currentHealthy: Schema.optionalKey(Schema.Number),
  desiredHealthy: Schema.optionalKey(Schema.Number),
  disruptedPods: Schema.optionalKey(Schema.Record(Schema.String, V1Time)),
  disruptionsAllowed: Schema.optionalKey(Schema.Number),
  expectedPods: Schema.optionalKey(Schema.Number),
  observedGeneration: Schema.optionalKey(Schema.Number),
});
export interface V1PodDisruptionBudgetStatus extends Schema.Schema.Type<typeof V1PodDisruptionBudgetStatus> {}

export const V1PodDisruptionBudget = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("policy/v1")),
  kind: Schema.optionalKey(Schema.Literal("PodDisruptionBudget")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1PodDisruptionBudgetSpec),
  status: Schema.optionalKey(V1PodDisruptionBudgetStatus),
});
export interface V1PodDisruptionBudget extends Schema.Schema.Type<typeof V1PodDisruptionBudget> {}

export const V1AggregationRule = Schema.Struct({
  clusterRoleSelectors: Schema.optionalKey(Schema.Array(V1LabelSelector)),
});
export interface V1AggregationRule extends Schema.Schema.Type<typeof V1AggregationRule> {}

export const V1PolicyRule = Schema.Struct({
  apiGroups: Schema.optionalKey(Schema.Array(Schema.String)),
  nonResourceURLs: Schema.optionalKey(Schema.Array(Schema.String)),
  resourceNames: Schema.optionalKey(Schema.Array(Schema.String)),
  resources: Schema.optionalKey(Schema.Array(Schema.String)),
  verbs: Schema.Array(Schema.String),
});
export interface V1PolicyRule extends Schema.Schema.Type<typeof V1PolicyRule> {}

export const V1ClusterRole = Schema.Struct({
  aggregationRule: Schema.optionalKey(V1AggregationRule),
  apiVersion: Schema.optionalKey(Schema.Literal("rbac.authorization.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("ClusterRole")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  rules: Schema.optionalKey(Schema.Array(V1PolicyRule)),
});
export interface V1ClusterRole extends Schema.Schema.Type<typeof V1ClusterRole> {}

export const V1RoleRef = Schema.Struct({
  apiGroup: Schema.optionalKey(Schema.String),
  kind: Schema.String,
  name: Schema.String,
});
export interface V1RoleRef extends Schema.Schema.Type<typeof V1RoleRef> {}

export const V1Subject = Schema.Struct({
  apiGroup: Schema.optionalKey(Schema.String),
  kind: Schema.String,
  name: Schema.String,
  namespace: Schema.optionalKey(Schema.String),
});
export interface V1Subject extends Schema.Schema.Type<typeof V1Subject> {}

export const V1ClusterRoleBinding = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("rbac.authorization.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("ClusterRoleBinding")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  roleRef: V1RoleRef,
  subjects: Schema.optionalKey(Schema.Array(V1Subject)),
});
export interface V1ClusterRoleBinding extends Schema.Schema.Type<typeof V1ClusterRoleBinding> {}

export const V1Role = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("rbac.authorization.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("Role")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  rules: Schema.optionalKey(Schema.Array(V1PolicyRule)),
});
export interface V1Role extends Schema.Schema.Type<typeof V1Role> {}

export const V1RoleBinding = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("rbac.authorization.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("RoleBinding")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  roleRef: V1RoleRef,
  subjects: Schema.optionalKey(Schema.Array(V1Subject)),
});
export interface V1RoleBinding extends Schema.Schema.Type<typeof V1RoleBinding> {}

export const V1PriorityClass = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("scheduling.k8s.io/v1")),
  description: Schema.optionalKey(Schema.String),
  globalDefault: Schema.optionalKey(Schema.Boolean),
  kind: Schema.optionalKey(Schema.Literal("PriorityClass")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  preemptionPolicy: Schema.optionalKey(Schema.String),
  value: Schema.optionalKey(Schema.Number),
});
export interface V1PriorityClass extends Schema.Schema.Type<typeof V1PriorityClass> {}

export const V1CustomResourceColumnDefinition = Schema.Struct({
  description: Schema.optionalKey(Schema.String),
  format: Schema.optionalKey(Schema.String),
  jsonPath: Schema.String,
  name: Schema.String,
  priority: Schema.optionalKey(Schema.Number),
  type: Schema.String,
});
export interface V1CustomResourceColumnDefinition extends Schema.Schema.Type<typeof V1CustomResourceColumnDefinition> {}

export const ApiextensionsV1ServiceReference = Schema.Struct({
  name: Schema.String,
  namespace: Schema.String,
  path: Schema.optionalKey(Schema.String),
  port: Schema.optionalKey(Schema.Number),
});
export interface ApiextensionsV1ServiceReference extends Schema.Schema.Type<typeof ApiextensionsV1ServiceReference> {}

export const ApiextensionsV1WebhookClientConfig = Schema.Struct({
  caBundle: Schema.optionalKey(Schema.String),
  service: Schema.optionalKey(ApiextensionsV1ServiceReference),
  url: Schema.optionalKey(Schema.String),
});
export interface ApiextensionsV1WebhookClientConfig extends Schema.Schema.Type<typeof ApiextensionsV1WebhookClientConfig> {}

export const V1WebhookConversion = Schema.Struct({
  clientConfig: Schema.optionalKey(ApiextensionsV1WebhookClientConfig),
  conversionReviewVersions: Schema.Array(Schema.String),
});
export interface V1WebhookConversion extends Schema.Schema.Type<typeof V1WebhookConversion> {}

export const V1CustomResourceConversion = Schema.Struct({
  strategy: Schema.String,
  webhook: Schema.optionalKey(V1WebhookConversion),
});
export interface V1CustomResourceConversion extends Schema.Schema.Type<typeof V1CustomResourceConversion> {}

export const V1CustomResourceDefinitionNames = Schema.Struct({
  categories: Schema.optionalKey(Schema.Array(Schema.String)),
  kind: Schema.String,
  listKind: Schema.optionalKey(Schema.String),
  plural: Schema.String,
  shortNames: Schema.optionalKey(Schema.Array(Schema.String)),
  singular: Schema.optionalKey(Schema.String),
});
export interface V1CustomResourceDefinitionNames extends Schema.Schema.Type<typeof V1CustomResourceDefinitionNames> {}

export const V1JSONSchemaPropsOrBool = Schema.Json;
export type V1JSONSchemaPropsOrBool = typeof V1JSONSchemaPropsOrBool.Type;

export const V1JSON = Schema.Json;
export type V1JSON = typeof V1JSON.Type;

export const V1JSONSchemaPropsOrStringArray = Schema.Json;
export type V1JSONSchemaPropsOrStringArray = typeof V1JSONSchemaPropsOrStringArray.Type;

export const V1ExternalDocumentation = Schema.Struct({
  description: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
});
export interface V1ExternalDocumentation extends Schema.Schema.Type<typeof V1ExternalDocumentation> {}

export const V1JSONSchemaPropsOrArray = Schema.Json;
export type V1JSONSchemaPropsOrArray = typeof V1JSONSchemaPropsOrArray.Type;

export const V1ValidationRule = Schema.Struct({
  fieldPath: Schema.optionalKey(Schema.String),
  message: Schema.optionalKey(Schema.String),
  messageExpression: Schema.optionalKey(Schema.String),
  optionalOldSelf: Schema.optionalKey(Schema.Boolean),
  reason: Schema.optionalKey(Schema.String),
  rule: Schema.String,
});
export interface V1ValidationRule extends Schema.Schema.Type<typeof V1ValidationRule> {}

export interface V1JSONSchemaProps {
  readonly $ref?: string;
  readonly $schema?: string;
  readonly additionalItems?: V1JSONSchemaPropsOrBool;
  readonly additionalProperties?: V1JSONSchemaPropsOrBool;
  readonly allOf?: ReadonlyArray<V1JSONSchemaProps>;
  readonly anyOf?: ReadonlyArray<V1JSONSchemaProps>;
  readonly default?: V1JSON;
  readonly definitions?: Readonly<Record<string, V1JSONSchemaProps>>;
  readonly dependencies?: Readonly<Record<string, V1JSONSchemaPropsOrStringArray>>;
  readonly description?: string;
  readonly enum?: ReadonlyArray<V1JSON>;
  readonly example?: V1JSON;
  readonly exclusiveMaximum?: boolean;
  readonly exclusiveMinimum?: boolean;
  readonly externalDocs?: V1ExternalDocumentation;
  readonly format?: string;
  readonly id?: string;
  readonly items?: V1JSONSchemaPropsOrArray;
  readonly maxItems?: number;
  readonly maxLength?: number;
  readonly maxProperties?: number;
  readonly maximum?: number;
  readonly minItems?: number;
  readonly minLength?: number;
  readonly minProperties?: number;
  readonly minimum?: number;
  readonly multipleOf?: number;
  readonly not?: V1JSONSchemaProps;
  readonly nullable?: boolean;
  readonly oneOf?: ReadonlyArray<V1JSONSchemaProps>;
  readonly pattern?: string;
  readonly patternProperties?: Readonly<Record<string, V1JSONSchemaProps>>;
  readonly properties?: Readonly<Record<string, V1JSONSchemaProps>>;
  readonly required?: ReadonlyArray<string>;
  readonly title?: string;
  readonly type?: string;
  readonly uniqueItems?: boolean;
  readonly "x-kubernetes-embedded-resource"?: boolean;
  readonly "x-kubernetes-int-or-string"?: boolean;
  readonly "x-kubernetes-list-map-keys"?: ReadonlyArray<string>;
  readonly "x-kubernetes-list-type"?: string;
  readonly "x-kubernetes-map-type"?: string;
  readonly "x-kubernetes-preserve-unknown-fields"?: boolean;
  readonly "x-kubernetes-validations"?: ReadonlyArray<V1ValidationRule>;
}
export const V1JSONSchemaProps: Schema.Codec<V1JSONSchemaProps> = Schema.Struct({
  $ref: Schema.optionalKey(Schema.String),
  $schema: Schema.optionalKey(Schema.String),
  additionalItems: Schema.optionalKey(V1JSONSchemaPropsOrBool),
  additionalProperties: Schema.optionalKey(V1JSONSchemaPropsOrBool),
  allOf: Schema.optionalKey(Schema.Array(Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  anyOf: Schema.optionalKey(Schema.Array(Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  default: Schema.optionalKey(V1JSON),
  definitions: Schema.optionalKey(Schema.Record(Schema.String, Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  dependencies: Schema.optionalKey(Schema.Record(Schema.String, V1JSONSchemaPropsOrStringArray)),
  description: Schema.optionalKey(Schema.String),
  enum: Schema.optionalKey(Schema.Array(V1JSON)),
  example: Schema.optionalKey(V1JSON),
  exclusiveMaximum: Schema.optionalKey(Schema.Boolean),
  exclusiveMinimum: Schema.optionalKey(Schema.Boolean),
  externalDocs: Schema.optionalKey(V1ExternalDocumentation),
  format: Schema.optionalKey(Schema.String),
  id: Schema.optionalKey(Schema.String),
  items: Schema.optionalKey(V1JSONSchemaPropsOrArray),
  maxItems: Schema.optionalKey(Schema.Number),
  maxLength: Schema.optionalKey(Schema.Number),
  maxProperties: Schema.optionalKey(Schema.Number),
  maximum: Schema.optionalKey(Schema.Number),
  minItems: Schema.optionalKey(Schema.Number),
  minLength: Schema.optionalKey(Schema.Number),
  minProperties: Schema.optionalKey(Schema.Number),
  minimum: Schema.optionalKey(Schema.Number),
  multipleOf: Schema.optionalKey(Schema.Number),
  not: Schema.optionalKey(Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps)),
  nullable: Schema.optionalKey(Schema.Boolean),
  oneOf: Schema.optionalKey(Schema.Array(Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  pattern: Schema.optionalKey(Schema.String),
  patternProperties: Schema.optionalKey(Schema.Record(Schema.String, Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  properties: Schema.optionalKey(Schema.Record(Schema.String, Schema.suspend((): Schema.Codec<V1JSONSchemaProps> => V1JSONSchemaProps))),
  required: Schema.optionalKey(Schema.Array(Schema.String)),
  title: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(Schema.String),
  uniqueItems: Schema.optionalKey(Schema.Boolean),
  "x-kubernetes-embedded-resource": Schema.optionalKey(Schema.Boolean),
  "x-kubernetes-int-or-string": Schema.optionalKey(Schema.Boolean),
  "x-kubernetes-list-map-keys": Schema.optionalKey(Schema.Array(Schema.String)),
  "x-kubernetes-list-type": Schema.optionalKey(Schema.String),
  "x-kubernetes-map-type": Schema.optionalKey(Schema.String),
  "x-kubernetes-preserve-unknown-fields": Schema.optionalKey(Schema.Boolean),
  "x-kubernetes-validations": Schema.optionalKey(Schema.Array(V1ValidationRule)),
});

export const V1CustomResourceValidation = Schema.Struct({
  openAPIV3Schema: Schema.optionalKey(V1JSONSchemaProps),
});
export interface V1CustomResourceValidation extends Schema.Schema.Type<typeof V1CustomResourceValidation> {}

export const V1SelectableField = Schema.Struct({
  jsonPath: Schema.String,
});
export interface V1SelectableField extends Schema.Schema.Type<typeof V1SelectableField> {}

export const V1CustomResourceSubresourceScale = Schema.Struct({
  labelSelectorPath: Schema.optionalKey(Schema.String),
  specReplicasPath: Schema.String,
  statusReplicasPath: Schema.String,
});
export interface V1CustomResourceSubresourceScale extends Schema.Schema.Type<typeof V1CustomResourceSubresourceScale> {}

export const V1CustomResourceSubresourceStatus = Schema.Record(Schema.String, Schema.Json);
export type V1CustomResourceSubresourceStatus = typeof V1CustomResourceSubresourceStatus.Type;

export const V1CustomResourceSubresources = Schema.Struct({
  scale: Schema.optionalKey(V1CustomResourceSubresourceScale),
  status: Schema.optionalKey(V1CustomResourceSubresourceStatus),
});
export interface V1CustomResourceSubresources extends Schema.Schema.Type<typeof V1CustomResourceSubresources> {}

export const V1CustomResourceDefinitionVersion = Schema.Struct({
  additionalPrinterColumns: Schema.optionalKey(Schema.Array(V1CustomResourceColumnDefinition)),
  deprecated: Schema.optionalKey(Schema.Boolean),
  deprecationWarning: Schema.optionalKey(Schema.String),
  name: Schema.String,
  schema: Schema.optionalKey(V1CustomResourceValidation),
  selectableFields: Schema.optionalKey(Schema.Array(V1SelectableField)),
  served: Schema.Boolean,
  storage: Schema.Boolean,
  subresources: Schema.optionalKey(V1CustomResourceSubresources),
});
export interface V1CustomResourceDefinitionVersion extends Schema.Schema.Type<typeof V1CustomResourceDefinitionVersion> {}

export const V1CustomResourceDefinitionSpec = Schema.Struct({
  conversion: Schema.optionalKey(V1CustomResourceConversion),
  group: Schema.String,
  names: V1CustomResourceDefinitionNames,
  preserveUnknownFields: Schema.optionalKey(Schema.Boolean),
  scope: Schema.String,
  versions: Schema.Array(V1CustomResourceDefinitionVersion),
});
export interface V1CustomResourceDefinitionSpec extends Schema.Schema.Type<typeof V1CustomResourceDefinitionSpec> {}

export const V1CustomResourceDefinitionCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  observedGeneration: Schema.optionalKey(Schema.Number),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1CustomResourceDefinitionCondition extends Schema.Schema.Type<typeof V1CustomResourceDefinitionCondition> {}

export const V1CustomResourceDefinitionStatus = Schema.Struct({
  acceptedNames: Schema.optionalKey(V1CustomResourceDefinitionNames),
  conditions: Schema.optionalKey(Schema.Array(V1CustomResourceDefinitionCondition)),
  observedGeneration: Schema.optionalKey(Schema.Number),
  storedVersions: Schema.optionalKey(Schema.Array(Schema.String)),
});
export interface V1CustomResourceDefinitionStatus extends Schema.Schema.Type<typeof V1CustomResourceDefinitionStatus> {}

export const V1CustomResourceDefinition = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apiextensions.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("CustomResourceDefinition")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: V1CustomResourceDefinitionSpec,
  status: Schema.optionalKey(V1CustomResourceDefinitionStatus),
});
export interface V1CustomResourceDefinition extends Schema.Schema.Type<typeof V1CustomResourceDefinition> {}

export const V1ShardInfo = Schema.Struct({
  selector: Schema.String,
});
export interface V1ShardInfo extends Schema.Schema.Type<typeof V1ShardInfo> {}

export const V1ListMeta = Schema.Struct({
  continue: Schema.optionalKey(Schema.String),
  remainingItemCount: Schema.optionalKey(Schema.Number),
  resourceVersion: Schema.optionalKey(Schema.String),
  selfLink: Schema.optionalKey(Schema.String),
  shardInfo: Schema.optionalKey(V1ShardInfo),
});
export interface V1ListMeta extends Schema.Schema.Type<typeof V1ListMeta> {}

export const V1StatusCause = Schema.Struct({
  field: Schema.optionalKey(Schema.String),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
});
export interface V1StatusCause extends Schema.Schema.Type<typeof V1StatusCause> {}

export const V1StatusDetails = Schema.Struct({
  causes: Schema.optionalKey(Schema.Array(V1StatusCause)),
  group: Schema.optionalKey(Schema.String),
  kind: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  retryAfterSeconds: Schema.optionalKey(Schema.Number),
  uid: Schema.optionalKey(Schema.String),
});
export interface V1StatusDetails extends Schema.Schema.Type<typeof V1StatusDetails> {}

export const V1Status = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  code: Schema.optionalKey(Schema.Number),
  details: Schema.optionalKey(V1StatusDetails),
  kind: Schema.optionalKey(Schema.String),
  message: Schema.optionalKey(Schema.String),
  metadata: Schema.optionalKey(V1ListMeta),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(Schema.String),
});
export interface V1Status extends Schema.Schema.Type<typeof V1Status> {}

export const ApiregistrationV1ServiceReference = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  port: Schema.optionalKey(Schema.Number),
});
export interface ApiregistrationV1ServiceReference extends Schema.Schema.Type<typeof ApiregistrationV1ServiceReference> {}

export const V1APIServiceSpec = Schema.Struct({
  caBundle: Schema.optionalKey(Schema.String),
  group: Schema.optionalKey(Schema.String),
  groupPriorityMinimum: Schema.Number,
  insecureSkipTLSVerify: Schema.optionalKey(Schema.Boolean),
  service: Schema.optionalKey(ApiregistrationV1ServiceReference),
  version: Schema.optionalKey(Schema.String),
  versionPriority: Schema.Number,
});
export interface V1APIServiceSpec extends Schema.Schema.Type<typeof V1APIServiceSpec> {}

export const V1APIServiceCondition = Schema.Struct({
  lastTransitionTime: Schema.optionalKey(V1Time),
  message: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  status: Schema.String,
  type: Schema.String,
});
export interface V1APIServiceCondition extends Schema.Schema.Type<typeof V1APIServiceCondition> {}

export const V1APIServiceStatus = Schema.Struct({
  conditions: Schema.optionalKey(Schema.Array(V1APIServiceCondition)),
});
export interface V1APIServiceStatus extends Schema.Schema.Type<typeof V1APIServiceStatus> {}

export const V1APIService = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.Literal("apiregistration.k8s.io/v1")),
  kind: Schema.optionalKey(Schema.Literal("APIService")),
  metadata: Schema.optionalKey(V1ObjectMeta),
  spec: Schema.optionalKey(V1APIServiceSpec),
  status: Schema.optionalKey(V1APIServiceStatus),
});
export interface V1APIService extends Schema.Schema.Type<typeof V1APIService> {}

/** The fields that are lists that are always there. The API gives one that is empty as null. */
export const LISTS: ReadonlySet<string> = new Set([
  "addresses",
  "admissionReviewVersions",
  "containers",
  "conversionReviewVersions",
  "monitors",
  "nodeSelectorTerms",
  "requestMappings",
  "rules",
  "validationActions",
  "values",
  "verbs",
  "versions",
]);

/** The kinds used, by name: where the API has each, and the Schema of an object of it. */
export const KINDS = {
  Namespace: { apiVersion: "v1", kind: "Namespace", plural: "namespaces", namespaced: false, schema: V1Namespace },
  ConfigMap: { apiVersion: "v1", kind: "ConfigMap", plural: "configmaps", namespaced: true, schema: V1ConfigMap },
  Event: { apiVersion: "v1", kind: "Event", plural: "events", namespaced: true, schema: V1Event },
  PersistentVolumeClaim: { apiVersion: "v1", kind: "PersistentVolumeClaim", plural: "persistentvolumeclaims", namespaced: true, schema: V1PersistentVolumeClaim },
  Pod: { apiVersion: "v1", kind: "Pod", plural: "pods", namespaced: true, schema: V1Pod },
  Secret: { apiVersion: "v1", kind: "Secret", plural: "secrets", namespaced: true, schema: V1Secret },
  ServiceAccount: { apiVersion: "v1", kind: "ServiceAccount", plural: "serviceaccounts", namespaced: true, schema: V1ServiceAccount },
  Service: { apiVersion: "v1", kind: "Service", plural: "services", namespaced: true, schema: V1Service },
  Node: { apiVersion: "v1", kind: "Node", plural: "nodes", namespaced: false, schema: V1Node },
  PersistentVolume: { apiVersion: "v1", kind: "PersistentVolume", plural: "persistentvolumes", namespaced: false, schema: V1PersistentVolume },
  MutatingWebhookConfiguration: { apiVersion: "admissionregistration.k8s.io/v1", kind: "MutatingWebhookConfiguration", plural: "mutatingwebhookconfigurations", namespaced: false, schema: V1MutatingWebhookConfiguration },
  ValidatingAdmissionPolicy: { apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingAdmissionPolicy", plural: "validatingadmissionpolicies", namespaced: false, schema: V1ValidatingAdmissionPolicy },
  ValidatingAdmissionPolicyBinding: { apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingAdmissionPolicyBinding", plural: "validatingadmissionpolicybindings", namespaced: false, schema: V1ValidatingAdmissionPolicyBinding },
  ValidatingWebhookConfiguration: { apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", plural: "validatingwebhookconfigurations", namespaced: false, schema: V1ValidatingWebhookConfiguration },
  CustomResourceDefinition: { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", plural: "customresourcedefinitions", namespaced: false, schema: V1CustomResourceDefinition },
  APIService: { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", plural: "apiservices", namespaced: false, schema: V1APIService },
  ControllerRevision: { apiVersion: "apps/v1", kind: "ControllerRevision", plural: "controllerrevisions", namespaced: true, schema: V1ControllerRevision },
  DaemonSet: { apiVersion: "apps/v1", kind: "DaemonSet", plural: "daemonsets", namespaced: true, schema: V1DaemonSet },
  Deployment: { apiVersion: "apps/v1", kind: "Deployment", plural: "deployments", namespaced: true, schema: V1Deployment },
  StatefulSet: { apiVersion: "apps/v1", kind: "StatefulSet", plural: "statefulsets", namespaced: true, schema: V1StatefulSet },
  HorizontalPodAutoscaler: { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", plural: "horizontalpodautoscalers", namespaced: true, schema: V2HorizontalPodAutoscaler },
  CronJob: { apiVersion: "batch/v1", kind: "CronJob", plural: "cronjobs", namespaced: true, schema: V1CronJob },
  Job: { apiVersion: "batch/v1", kind: "Job", plural: "jobs", namespaced: true, schema: V1Job },
  Lease: { apiVersion: "coordination.k8s.io/v1", kind: "Lease", plural: "leases", namespaced: true, schema: V1Lease },
  EndpointSlice: { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", plural: "endpointslices", namespaced: true, schema: V1EndpointSlice },
  NetworkPolicy: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", plural: "networkpolicies", namespaced: true, schema: V1NetworkPolicy },
  RuntimeClass: { apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", plural: "runtimeclasses", namespaced: false, schema: V1RuntimeClass },
  PodDisruptionBudget: { apiVersion: "policy/v1", kind: "PodDisruptionBudget", plural: "poddisruptionbudgets", namespaced: true, schema: V1PodDisruptionBudget },
  ClusterRoleBinding: { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRoleBinding", plural: "clusterrolebindings", namespaced: false, schema: V1ClusterRoleBinding },
  ClusterRole: { apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRole", plural: "clusterroles", namespaced: false, schema: V1ClusterRole },
  RoleBinding: { apiVersion: "rbac.authorization.k8s.io/v1", kind: "RoleBinding", plural: "rolebindings", namespaced: true, schema: V1RoleBinding },
  Role: { apiVersion: "rbac.authorization.k8s.io/v1", kind: "Role", plural: "roles", namespaced: true, schema: V1Role },
  PriorityClass: { apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", plural: "priorityclasses", namespaced: false, schema: V1PriorityClass },
} as const;
