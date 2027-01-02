/** What the log's access applier is given to apply (./access.ts), as alasio's command line says it (cli/src/manifests/log.ts). */
/** What a principal may do on a topic or a group: its name, a prefix of names or one name, and the operations. */
export interface LogAcl {
  readonly resource: "topic" | "group";
  readonly name: string;
  readonly pattern: "literal" | "prefixed";
  readonly operations: readonly ("read" | "write" | "describe")[];
}

/**
 * A topic: its partitions, how long and how much of each it keeps, and its other
 * configurations of its own, by Kafka's names; and, of one read in its records' order by key,
 * the group that reads it, no partition added while it has a member or records to read
 * (./access.ts).
 */
export interface LogTopic {
  readonly name: string;
  readonly partitions: number;
  readonly readInOrderBy?: string;
  readonly retentionMs: number;
  readonly retentionBytes: number;
  readonly configs: Readonly<Record<string, string>>;
}

/** A principal of the log, and what it may do. */
export interface LogPrincipalAccess {
  readonly name: string;
  readonly acls: readonly LogAcl[];
}

/**
 * What the log gives an environment (environmentAccess): its principals, each with, where
 * alasio's command line makes it for a branch (./access.ts), its password; and its topics.
 */
export interface EnvironmentLogAccess {
  readonly principals: readonly (LogPrincipalAccess & { readonly password?: string })[];
  readonly topics: readonly LogTopic[];
}

/**
 * What the access applier applies: the topics, and each principal's ACLs, its password read
 * from the access Secret by its name, one of LOG_PRINCIPALS.
 */
export interface LogAccess {
  readonly topics: readonly LogTopic[];
  readonly principals: readonly LogPrincipalAccess[];
}
