# Esch: Ontology-Based SaaS Data Platform

## Executive Summary

Esch is a Foundry-class Ontology system built on PlanetScale (MySQL/Vitess), Redpanda (Kafka-compatible streaming), and Redis. It provides a semantic data layer for modeling real-world entities, a kinetic layer for actions and mutations, bidirectional sync with external systems, and fine-grained security controls.

**Core Stack:**
- **Runtime**: TypeScript / Node.js
- **Database**: PlanetScale (MySQL 8 / Vitess)
- **Streaming**: Redpanda (Kafka API compatible)
- **Cache/Search**: Redis Stack (JSON + RediSearch)
- **ORM**: Drizzle ORM

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              CLIENT LAYER                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│  TypeScript SDK (Generated)  │  REST/GraphQL API  │  Object Explorer UI     │
└─────────────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              SERVICE LAYER                                   │
├───────────────┬───────────────┬───────────────┬─────────────────────────────┤
│ Ontology API  │ Objects API   │ Actions API   │ Query Engine                │
│ (Schema Mgmt) │ (CRUD + Links)│ (Mutations)   │ (Search/Traverse)           │
└───────────────┴───────────────┴───────────────┴─────────────────────────────┘
                                        │
                                        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              POLICY ENGINE                                   │
│  Row-Level Security (Restricted Views) │ Column-Level Security (MDO)        │
│  Role-Based Access Control             │ ACL Materialization                 │
└─────────────────────────────────────────────────────────────────────────────┘
                                        │
                    ┌───────────────────┼───────────────────┐
                    ▼                   ▼                   ▼
┌───────────────────────┐  ┌─────────────────────┐  ┌─────────────────────────┐
│     PlanetScale       │  │       Redis         │  │       Redpanda          │
│  (Ontology + Objects) │  │  (Cache + Search)   │  │  (Events + CDC)         │
│                       │  │                     │  │                         │
│  • Object Types       │  │  • Object Docs      │  │  • Ingest Topics        │
│  • Property Types     │  │  • Query Cache      │  │  • Outbox Topics        │
│  • Link Types         │  │  • RediSearch Index │  │  • CDC Streams          │
│  • Objects + Values   │  │  • Session State    │  │  • Writeback Events     │
│  • Links              │  │                     │  │                         │
│  • Actions + Effects  │  │                     │  │                         │
│  • ACL Snapshots      │  │                     │  │                         │
└───────────────────────┘  └─────────────────────┘  └─────────────────────────┘
                                        │
                    ┌───────────────────┴───────────────────┐
                    ▼                                       ▼
┌─────────────────────────────────┐       ┌─────────────────────────────────┐
│       Streaming Indexer         │       │        Batch Indexer            │
│  (Real-time CDC processing)     │       │  (Backfills & reindexing)       │
└─────────────────────────────────┘       └─────────────────────────────────┘
                    │                                       │
                    └───────────────────┬───────────────────┘
                                        ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         EXTERNAL SYSTEMS                                     │
│  Databases │ SaaS APIs │ Data Warehouses │ Event Streams │ File Systems     │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Core Concepts

### 1. Semantic Layer (Ontology)

The ontology defines the structure of your data domain:

| Concept | Description |
|---------|-------------|
| **Object Type** | A class of real-world entities (e.g., `Customer`, `Order`, `Device`) |
| **Property Type** | An attribute on an object type with typed values |
| **Link Type** | A relationship between two object types with cardinality |
| **Interface** | Polymorphic contract that object types can implement |
| **Data Source** | External system providing data (dataset, stream, API) |

### 2. Kinetic Layer (Actions)

Actions are the mechanism for mutations:

| Concept | Description |
|---------|-------------|
| **Action Type** | Definition of a mutation with params, rules, and side effects |
| **Action** | An instance of an action execution with audit trail |
| **Action Effect** | Record of changes made by an action (for undo/revert) |
| **Side Effect** | Webhooks, notifications, or writeback triggered by actions |

### 3. Security Model

| Mechanism | Scope | Implementation |
|-----------|-------|----------------|
| **Restricted Views** | Row-level | Policy → SQL predicate → ACL materialization |
| **MDO (Multi-Datasource Objects)** | Column-level | Property → Input mapping → source-level policies |
| **Roles & Permissions** | Resource-level | RBAC over ontology resources |

### 4. Bidirectional Sync

| Direction | Mechanism |
|-----------|-----------|
| **Ingest** | CDC/API → Redpanda → Indexer → Objects/Links |
| **Writeback** | Action → Outbox → Redpanda → Connector → External System |

---

## Data Model (Drizzle Schema)

### Directory Structure

```
packages/
├── db/
│   ├── src/
│   │   ├── schema/
│   │   │   ├── index.ts
│   │   │   ├── ontology.ts      # Object types, properties, links, interfaces
│   │   │   ├── objects.ts       # Object instances, values, links
│   │   │   ├── actions.ts       # Action types, actions, effects
│   │   │   ├── security.ts      # Policies, ACLs, roles
│   │   │   ├── datasources.ts   # Input sources, mappings
│   │   │   └── enums.ts         # Shared enums
│   │   ├── client.ts            # Drizzle client setup
│   │   └── index.ts
│   ├── drizzle.config.ts
│   └── package.json
```

### Schema: Ontology Metadata

```typescript
// packages/db/src/schema/ontology.ts
import {
  mysqlTable,
  varchar,
  text,
  json,
  boolean,
  int,
  timestamp,
  index,
  uniqueIndex,
  primaryKey,
} from 'drizzle-orm/mysql-core';
import { valueTypeEnum, cardinalityEnum } from './enums';

// Object Types - defines classes of entities
export const objectTypes = mysqlTable('object_types', {
  id: varchar('id', { length: 26 }).primaryKey(),              // ULID
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),
  icon: varchar('icon', { length: 64 }),                       // Icon identifier
  color: varchar('color', { length: 7 }),                      // Hex color
  titleProperty: varchar('title_property', { length: 26 }),    // Primary display property
  metadata: json('metadata').$type<Record<string, unknown>>(),
  version: int('version').notNull().default(1),
  isArchived: boolean('is_archived').notNull().default(false),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_object_types_name').on(t.name),
  ixArchived: index('ix_object_types_archived').on(t.isArchived),
}));

// Property Types - attributes on object types
export const propertyTypes = mysqlTable('property_types', {
  id: varchar('id', { length: 26 }).primaryKey(),
  objectTypeId: varchar('object_type_id', { length: 26 }).notNull(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),
  valueType: valueTypeEnum('value_type').notNull(),
  isRequired: boolean('is_required').notNull().default(false),
  isReadOnly: boolean('is_read_only').notNull().default(false),
  isUnique: boolean('is_unique').notNull().default(false),
  isIndexed: boolean('is_indexed').notNull().default(false),
  defaultValue: json('default_value'),
  constraints: json('constraints').$type<{
    min?: number;
    max?: number;
    minLength?: number;
    maxLength?: number;
    pattern?: string;
    enum?: string[];
    precision?: number;
    scale?: number;
  }>(),
  renderHints: json('render_hints').$type<{
    widget?: string;
    format?: string;
    placeholder?: string;
  }>(),
  metadata: json('metadata').$type<Record<string, unknown>>(),
  ordinal: int('ordinal').notNull().default(0),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxObjProp: uniqueIndex('ux_property_object_name').on(t.objectTypeId, t.name),
  ixObj: index('ix_property_object').on(t.objectTypeId),
  ixValueType: index('ix_property_value_type').on(t.valueType),
}));

// Link Types - relationships between object types
export const linkTypes = mysqlTable('link_types', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),
  srcObjectTypeId: varchar('src_object_type_id', { length: 26 }).notNull(),
  dstObjectTypeId: varchar('dst_object_type_id', { length: 26 }).notNull(),
  cardinality: cardinalityEnum('cardinality').notNull().default('many_to_many'),
  inverseName: varchar('inverse_name', { length: 128 }),       // Name when traversing backward
  metadata: json('metadata').$type<Record<string, unknown>>(),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_link_types_name').on(t.name),
  ixSrc: index('ix_link_src').on(t.srcObjectTypeId),
  ixDst: index('ix_link_dst').on(t.dstObjectTypeId),
}));

// Interfaces - polymorphic contracts
export const interfaces = mysqlTable('interfaces', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),
  definition: json('definition').$type<{
    requiredProperties: Array<{
      name: string;
      valueType: string;
    }>;
    requiredLinks?: Array<{
      name: string;
      targetInterface?: string;
    }>;
  }>().notNull(),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_interfaces_name').on(t.name),
}));

// Interface Implementations - which object types implement which interfaces
export const interfaceImpls = mysqlTable('interface_impls', {
  interfaceId: varchar('interface_id', { length: 26 }).notNull(),
  objectTypeId: varchar('object_type_id', { length: 26 }).notNull(),
  propertyMappings: json('property_mappings').$type<Record<string, string>>(), // interface prop -> object prop
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  pk: primaryKey({ columns: [t.interfaceId, t.objectTypeId] }),
  ixObj: index('ix_interface_obj').on(t.objectTypeId),
}));
```

### Schema: Enums

```typescript
// packages/db/src/schema/enums.ts
import { mysqlEnum } from 'drizzle-orm/mysql-core';

export const valueTypeEnum = mysqlEnum('value_type', [
  'string',
  'int',
  'float',
  'decimal',
  'boolean',
  'date',
  'datetime',
  'timestamp',
  'json',
  'array',
  'struct',
  'enum',
  'reference',    // FK to another object
  'attachment',   // File/media reference
  'geopoint',     // Lat/lng
  'geoshape',     // GeoJSON
  'vector',       // Embedding vector
  'markdown',     // Rich text
]);

export const cardinalityEnum = mysqlEnum('cardinality', [
  'one_to_one',
  'one_to_many',
  'many_to_one',
  'many_to_many',
]);

export const actionStatusEnum = mysqlEnum('action_status', [
  'pending',
  'validating',
  'applying',
  'applied',
  'failed',
  'reverted',
]);

export const effectKindEnum = mysqlEnum('effect_kind', [
  'object_create',
  'object_update',
  'object_delete',
  'link_create',
  'link_delete',
  'property_change',
]);

export const datasourceKindEnum = mysqlEnum('datasource_kind', [
  'database',
  'stream',
  'api',
  'file',
  'webhook',
]);

export const permissionEnum = mysqlEnum('permission', [
  'read',
  'write',
  'delete',
  'admin',
]);

export const resourceTypeEnum = mysqlEnum('resource_type', [
  'ontology',
  'object_type',
  'link_type',
  'action_type',
  'interface',
  'object',
  'datasource',
]);
```

### Schema: Objects & Links

```typescript
// packages/db/src/schema/objects.ts
import {
  mysqlTable,
  varchar,
  text,
  json,
  boolean,
  int,
  datetime,
  timestamp,
  decimal,
  index,
  uniqueIndex,
  primaryKey,
} from 'drizzle-orm/mysql-core';

// Objects - instances of object types (hybrid doc + EAV)
export const objects = mysqlTable('objects', {
  id: varchar('id', { length: 26 }).primaryKey(),
  objectTypeId: varchar('object_type_id', { length: 26 }).notNull(),

  // Denormalized document for fast reads
  doc: json('doc').$type<Record<string, unknown>>().notNull(),

  // Bitemporal fields
  validFrom: datetime('valid_from', { mode: 'date' }).notNull(),
  validTo: datetime('valid_to', { mode: 'date' }),              // null = currently valid
  txFrom: datetime('tx_from', { mode: 'date' }).notNull(),       // transaction time
  txTo: datetime('tx_to', { mode: 'date' }),                     // null = current version

  // Soft delete
  isDeleted: boolean('is_deleted').notNull().default(false),
  deletedAt: datetime('deleted_at', { mode: 'date' }),
  deletedBy: varchar('deleted_by', { length: 128 }),

  // Provenance
  sourceSystem: varchar('source_system', { length: 128 }),
  sourceRecordId: varchar('source_record_id', { length: 256 }),
  sourceChecksum: varchar('source_checksum', { length: 64 }),    // For change detection

  // Audit
  createdBy: varchar('created_by', { length: 128 }),
  updatedBy: varchar('updated_by', { length: 128 }),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  ixType: index('ix_objects_type').on(t.objectTypeId),
  ixValid: index('ix_objects_valid').on(t.validFrom, t.validTo),
  ixTx: index('ix_objects_tx').on(t.txFrom, t.txTo),
  ixSource: index('ix_objects_source').on(t.sourceSystem, t.sourceRecordId),
  ixDeleted: index('ix_objects_deleted').on(t.isDeleted),
}));

// Object Values - EAV table for typed queries and indexing
export const objectValues = mysqlTable('object_values', {
  objectId: varchar('object_id', { length: 26 }).notNull(),
  propertyTypeId: varchar('property_type_id', { length: 26 }).notNull(),

  // Typed columns (only one populated based on value type)
  vString: varchar('v_string', { length: 4096 }),
  vText: text('v_text'),
  vInt: int('v_int'),
  vFloat: decimal('v_float', { precision: 20, scale: 10 }),
  vBool: boolean('v_bool'),
  vDate: datetime('v_date', { mode: 'date' }),
  vJson: json('v_json'),

  // For array/multi-value properties
  arrayIndex: int('array_index'),

  // Metadata
  isNull: boolean('is_null').notNull().default(false),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  pk: primaryKey({ columns: [t.objectId, t.propertyTypeId] }),
  ixProp: index('ix_ov_prop').on(t.propertyTypeId),
  ixString: index('ix_ov_string').on(t.vString),
  ixInt: index('ix_ov_int').on(t.vInt),
  ixDate: index('ix_ov_date').on(t.vDate),
}));

// Links - relationships between objects
export const links = mysqlTable('links', {
  id: varchar('id', { length: 26 }).primaryKey(),
  linkTypeId: varchar('link_type_id', { length: 26 }).notNull(),
  srcObjectId: varchar('src_object_id', { length: 26 }).notNull(),
  dstObjectId: varchar('dst_object_id', { length: 26 }).notNull(),

  // Link properties (for attributed relationships)
  properties: json('properties').$type<Record<string, unknown>>(),

  // Bitemporal
  validFrom: datetime('valid_from', { mode: 'date' }).notNull(),
  validTo: datetime('valid_to', { mode: 'date' }),
  txFrom: datetime('tx_from', { mode: 'date' }).notNull(),
  txTo: datetime('tx_to', { mode: 'date' }),

  // Provenance
  sourceSystem: varchar('source_system', { length: 128 }),
  sourceRecordId: varchar('source_record_id', { length: 256 }),

  // Audit
  createdBy: varchar('created_by', { length: 128 }),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  // Unique edge per time slice
  uxEdge: uniqueIndex('ux_edge').on(t.linkTypeId, t.srcObjectId, t.dstObjectId, t.txTo),
  ixLinkType: index('ix_links_type').on(t.linkTypeId),
  ixSrc: index('ix_links_src').on(t.srcObjectId),
  ixDst: index('ix_links_dst').on(t.dstObjectId),
  ixValid: index('ix_links_valid').on(t.validFrom, t.validTo),
}));

// Object History - audit log for all object changes
export const objectHistory = mysqlTable('object_history', {
  id: varchar('id', { length: 26 }).primaryKey(),
  objectId: varchar('object_id', { length: 26 }).notNull(),
  actionId: varchar('action_id', { length: 26 }),               // Link to action that caused change
  changeType: varchar('change_type', { length: 16 }).notNull(), // create, update, delete
  beforeDoc: json('before_doc').$type<Record<string, unknown>>(),
  afterDoc: json('after_doc').$type<Record<string, unknown>>(),
  changedFields: json('changed_fields').$type<string[]>(),
  changedBy: varchar('changed_by', { length: 128 }).notNull(),
  changedAt: timestamp('changed_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  ixObject: index('ix_history_object').on(t.objectId),
  ixAction: index('ix_history_action').on(t.actionId),
  ixChangedAt: index('ix_history_changed_at').on(t.changedAt),
}));
```

### Schema: Actions

```typescript
// packages/db/src/schema/actions.ts
import {
  mysqlTable,
  varchar,
  text,
  json,
  boolean,
  timestamp,
  index,
  uniqueIndex,
  primaryKey,
} from 'drizzle-orm/mysql-core';
import { actionStatusEnum, effectKindEnum } from './enums';

// Action Types - definitions of available actions
export const actionTypes = mysqlTable('action_types', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),

  // Target scope
  targetObjectTypeId: varchar('target_object_type_id', { length: 26 }),
  targetInterfaceId: varchar('target_interface_id', { length: 26 }),
  isGlobal: boolean('is_global').notNull().default(false),      // Can run without target object

  // Parameter schema (JSON Schema)
  paramSchema: json('param_schema').$type<{
    type: 'object';
    properties: Record<string, unknown>;
    required?: string[];
  }>().notNull(),

  // Validation rules
  rules: json('rules').$type<{
    preconditions?: Array<{ expression: string; message: string }>;
    postconditions?: Array<{ expression: string; message: string }>;
    submissionCriteria?: Array<{ expression: string; message: string }>;
  }>(),

  // Side effects configuration
  sideEffects: json('side_effects').$type<{
    webhooks?: Array<{ url: string; events: string[] }>;
    notifications?: Array<{ channel: string; template: string }>;
    writeback?: { enabled: boolean; targetSystem?: string };
  }>(),

  // Permissions
  permissions: json('permissions').$type<{
    allowedRoles?: string[];
    allowedUsers?: string[];
    requireApproval?: boolean;
    approverRoles?: string[];
  }>(),

  // Behavior
  isRevertible: boolean('is_revertible').notNull().default(true),
  isIdempotent: boolean('is_idempotent').notNull().default(false),
  timeoutMs: varchar('timeout_ms', { length: 16 }).default('30000'),

  metadata: json('metadata').$type<Record<string, unknown>>(),
  isArchived: boolean('is_archived').notNull().default(false),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_action_types_name').on(t.name),
  ixTargetObj: index('ix_action_types_target_obj').on(t.targetObjectTypeId),
  ixTargetIface: index('ix_action_types_target_iface').on(t.targetInterfaceId),
}));

// Actions - instances of action executions
export const actions = mysqlTable('actions', {
  id: varchar('id', { length: 26 }).primaryKey(),
  actionTypeId: varchar('action_type_id', { length: 26 }).notNull(),

  // Target object (if applicable)
  targetObjectId: varchar('target_object_id', { length: 26 }),

  // Execution context
  actorId: varchar('actor_id', { length: 128 }).notNull(),
  actorType: varchar('actor_type', { length: 32 }).notNull().default('user'), // user, system, agent
  correlationId: varchar('correlation_id', { length: 64 }),     // For request tracing

  // Input/Output
  params: json('params').$type<Record<string, unknown>>().notNull(),
  result: json('result').$type<Record<string, unknown>>(),

  // Status
  status: actionStatusEnum('status').notNull().default('pending'),
  errorCode: varchar('error_code', { length: 64 }),
  errorMessage: text('error_message'),

  // Timing
  startedAt: timestamp('started_at', { mode: 'date' }),
  completedAt: timestamp('completed_at', { mode: 'date' }),

  // Revert tracking
  revertedAt: timestamp('reverted_at', { mode: 'date' }),
  revertedBy: varchar('reverted_by', { length: 128 }),
  revertActionId: varchar('revert_action_id', { length: 26 }),  // Action that reverted this one
  originalActionId: varchar('original_action_id', { length: 26 }), // If this is a revert action

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  ixType: index('ix_actions_type').on(t.actionTypeId),
  ixActor: index('ix_actions_actor').on(t.actorId),
  ixTarget: index('ix_actions_target').on(t.targetObjectId),
  ixStatus: index('ix_actions_status').on(t.status),
  ixCorrelation: index('ix_actions_correlation').on(t.correlationId),
  ixCreatedAt: index('ix_actions_created_at').on(t.createdAt),
}));

// Action Effects - changes made by an action (for audit and undo)
export const actionEffects = mysqlTable('action_effects', {
  id: varchar('id', { length: 26 }).primaryKey(),
  actionId: varchar('action_id', { length: 26 }).notNull(),

  kind: effectKindEnum('kind').notNull(),
  ordinal: varchar('ordinal', { length: 8 }).notNull().default('0'), // Order of effects

  // Affected entity
  objectId: varchar('object_id', { length: 26 }),
  linkId: varchar('link_id', { length: 26 }),
  propertyTypeId: varchar('property_type_id', { length: 26 }),

  // Before/after state for reverting
  beforeValue: json('before_value'),
  afterValue: json('after_value'),

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  ixAction: index('ix_effects_action').on(t.actionId),
  ixObject: index('ix_effects_object').on(t.objectId),
  ixLink: index('ix_effects_link').on(t.linkId),
}));

// Action Outbox - for reliable event publishing
export const actionOutbox = mysqlTable('action_outbox', {
  id: varchar('id', { length: 26 }).primaryKey(),
  actionId: varchar('action_id', { length: 26 }).notNull(),

  topic: varchar('topic', { length: 256 }).notNull(),
  partitionKey: varchar('partition_key', { length: 256 }),
  payload: json('payload').$type<Record<string, unknown>>().notNull(),

  // Delivery tracking
  publishedAt: timestamp('published_at', { mode: 'date' }),
  publishAttempts: varchar('publish_attempts', { length: 8 }).default('0'),
  lastError: text('last_error'),

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  ixAction: index('ix_outbox_action').on(t.actionId),
  ixPending: index('ix_outbox_pending').on(t.publishedAt),
}));
```

### Schema: Security

```typescript
// packages/db/src/schema/security.ts
import {
  mysqlTable,
  varchar,
  text,
  json,
  boolean,
  timestamp,
  index,
  uniqueIndex,
  primaryKey,
} from 'drizzle-orm/mysql-core';
import { permissionEnum, resourceTypeEnum } from './enums';

// Restricted Policies - row-level security definitions
export const restrictedPolicies = mysqlTable('restricted_policies', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  description: text('description'),

  // Policy definition
  definition: json('definition').$type<{
    // Expression language for policy (compiled to SQL predicate)
    expression: string;
    // Variables available in expression
    variables?: Record<string, { source: string; path: string }>;
  }>().notNull(),

  // Compiled SQL predicate (cached)
  compiledPredicate: text('compiled_predicate'),

  isActive: boolean('is_active').notNull().default(true),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_restricted_policies_name').on(t.name),
}));

// Object ACL - materialized row-level permissions
export const objectAcl = mysqlTable('object_acl', {
  principalId: varchar('principal_id', { length: 128 }).notNull(),
  principalType: varchar('principal_type', { length: 16 }).notNull().default('user'), // user, group, role
  objectId: varchar('object_id', { length: 26 }).notNull(),

  // Permissions
  canRead: boolean('can_read').notNull().default(false),
  canWrite: boolean('can_write').notNull().default(false),
  canDelete: boolean('can_delete').notNull().default(false),

  // Source policy
  policyId: varchar('policy_id', { length: 26 }),

  // Validity
  expiresAt: timestamp('expires_at', { mode: 'date' }),

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  pk: primaryKey({ columns: [t.principalId, t.objectId] }),
  ixObject: index('ix_acl_object').on(t.objectId),
  ixPrincipal: index('ix_acl_principal').on(t.principalId, t.principalType),
  ixPolicy: index('ix_acl_policy').on(t.policyId),
}));

// Roles - named permission groups
export const roles = mysqlTable('roles', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),
  isSystem: boolean('is_system').notNull().default(false),     // Built-in roles
  metadata: json('metadata').$type<Record<string, unknown>>(),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_roles_name').on(t.name),
}));

// Role Bindings - assign roles to principals
export const roleBindings = mysqlTable('role_bindings', {
  roleId: varchar('role_id', { length: 26 }).notNull(),
  principalId: varchar('principal_id', { length: 128 }).notNull(),
  principalType: varchar('principal_type', { length: 16 }).notNull().default('user'),

  // Scope (optional - limit role to specific resources)
  scopeType: resourceTypeEnum('scope_type'),
  scopeId: varchar('scope_id', { length: 26 }),

  grantedBy: varchar('granted_by', { length: 128 }),
  expiresAt: timestamp('expires_at', { mode: 'date' }),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  pk: primaryKey({ columns: [t.roleId, t.principalId] }),
  ixPrincipal: index('ix_role_bindings_principal').on(t.principalId),
}));

// Resource Permissions - permissions on ontology resources
export const resourcePermissions = mysqlTable('resource_permissions', {
  roleId: varchar('role_id', { length: 26 }).notNull(),
  resourceType: resourceTypeEnum('resource_type').notNull(),
  resourceId: varchar('resource_id', { length: 26 }).notNull(),
  permission: permissionEnum('permission').notNull(),

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  pk: primaryKey({ columns: [t.roleId, t.resourceType, t.resourceId, t.permission] }),
  ixResource: index('ix_resource_permissions_resource').on(t.resourceType, t.resourceId),
}));

// API Keys - for service authentication
export const apiKeys = mysqlTable('api_keys', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  keyHash: varchar('key_hash', { length: 64 }).notNull(),       // SHA-256 of the key
  keyPrefix: varchar('key_prefix', { length: 8 }).notNull(),    // First 8 chars for identification

  principalId: varchar('principal_id', { length: 128 }).notNull(),
  principalType: varchar('principal_type', { length: 16 }).notNull().default('service'),

  scopes: json('scopes').$type<string[]>(),                     // Allowed scopes

  expiresAt: timestamp('expires_at', { mode: 'date' }),
  lastUsedAt: timestamp('last_used_at', { mode: 'date' }),
  revokedAt: timestamp('revoked_at', { mode: 'date' }),

  createdBy: varchar('created_by', { length: 128 }),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  uxPrefix: uniqueIndex('ux_api_keys_prefix').on(t.keyPrefix),
  ixPrincipal: index('ix_api_keys_principal').on(t.principalId),
}));
```

### Schema: Data Sources

```typescript
// packages/db/src/schema/datasources.ts
import {
  mysqlTable,
  varchar,
  text,
  json,
  boolean,
  timestamp,
  index,
  uniqueIndex,
  primaryKey,
} from 'drizzle-orm/mysql-core';
import { datasourceKindEnum } from './enums';

// Data Sources - external systems providing data
export const datasources = mysqlTable('datasources', {
  id: varchar('id', { length: 26 }).primaryKey(),
  name: varchar('name', { length: 128 }).notNull(),
  displayName: varchar('display_name', { length: 256 }),
  description: text('description'),

  kind: datasourceKindEnum('kind').notNull(),

  // Connection config (encrypted at rest)
  connectionConfig: json('connection_config').$type<{
    // Database
    host?: string;
    port?: number;
    database?: string;
    username?: string;
    // Credentials stored separately in secrets manager
    credentialRef?: string;
    // Stream
    bootstrapServers?: string;
    topic?: string;
    // API
    baseUrl?: string;
    authType?: 'none' | 'basic' | 'bearer' | 'oauth2';
  }>().notNull(),

  // Sync config
  syncConfig: json('sync_config').$type<{
    mode: 'full' | 'incremental' | 'cdc';
    schedule?: string;                    // Cron expression
    incrementalColumn?: string;
    primaryKeyColumns?: string[];
    softDeleteColumn?: string;
  }>(),

  // Status
  isActive: boolean('is_active').notNull().default(true),
  lastSyncAt: timestamp('last_sync_at', { mode: 'date' }),
  lastSyncStatus: varchar('last_sync_status', { length: 32 }),
  lastSyncError: text('last_sync_error'),

  metadata: json('metadata').$type<Record<string, unknown>>(),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxName: uniqueIndex('ux_datasources_name').on(t.name),
  ixKind: index('ix_datasources_kind').on(t.kind),
  ixActive: index('ix_datasources_active').on(t.isActive),
}));

// Object Type Inputs - maps object types to datasources
export const objectTypeInputs = mysqlTable('object_type_inputs', {
  id: varchar('id', { length: 26 }).primaryKey(),
  objectTypeId: varchar('object_type_id', { length: 26 }).notNull(),
  datasourceId: varchar('datasource_id', { length: 26 }).notNull(),

  // Source table/view/query
  sourceRef: varchar('source_ref', { length: 256 }).notNull(),  // table name, query, etc.

  // Primary key mapping
  primaryKeyMapping: json('primary_key_mapping').$type<{
    sourceColumns: string[];
    strategy: 'direct' | 'composite' | 'generated';
  }>().notNull(),

  // Row-level policy
  restrictedPolicyId: varchar('restricted_policy_id', { length: 26 }),

  // Priority (for MDO - which source wins for conflicts)
  priority: varchar('priority', { length: 8 }).notNull().default('0'),

  isActive: boolean('is_active').notNull().default(true),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
  updatedAt: timestamp('updated_at', { mode: 'date' }).onUpdateNow().notNull(),
}, (t) => ({
  uxObjDs: uniqueIndex('ux_object_type_inputs').on(t.objectTypeId, t.datasourceId),
  ixObj: index('ix_input_object').on(t.objectTypeId),
  ixDs: index('ix_input_ds').on(t.datasourceId),
}));

// Property Input Mappings - maps properties to source columns (MDO)
export const propertyInputMappings = mysqlTable('property_input_mappings', {
  id: varchar('id', { length: 26 }).primaryKey(),
  propertyTypeId: varchar('property_type_id', { length: 26 }).notNull(),
  objectTypeInputId: varchar('object_type_input_id', { length: 26 }).notNull(),

  // Source column
  sourceColumn: varchar('source_column', { length: 128 }).notNull(),

  // Transformation
  transform: json('transform').$type<{
    type: 'direct' | 'expression' | 'lookup';
    expression?: string;
    lookupTable?: string;
  }>(),

  // Column-level policy (optional override)
  restrictedPolicyId: varchar('restricted_policy_id', { length: 26 }),

  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  uxPropInput: uniqueIndex('ux_prop_input').on(t.propertyTypeId, t.objectTypeInputId),
  ixProp: index('ix_mapping_prop').on(t.propertyTypeId),
  ixInput: index('ix_mapping_input').on(t.objectTypeInputId),
}));

// Sync Jobs - tracking sync executions
export const syncJobs = mysqlTable('sync_jobs', {
  id: varchar('id', { length: 26 }).primaryKey(),
  datasourceId: varchar('datasource_id', { length: 26 }).notNull(),

  status: varchar('status', { length: 32 }).notNull().default('pending'),
  mode: varchar('mode', { length: 32 }).notNull(),              // full, incremental, cdc

  // Progress
  recordsProcessed: varchar('records_processed', { length: 32 }).default('0'),
  recordsCreated: varchar('records_created', { length: 32 }).default('0'),
  recordsUpdated: varchar('records_updated', { length: 32 }).default('0'),
  recordsDeleted: varchar('records_deleted', { length: 32 }).default('0'),
  recordsErrored: varchar('records_errored', { length: 32 }).default('0'),

  // Timing
  startedAt: timestamp('started_at', { mode: 'date' }),
  completedAt: timestamp('completed_at', { mode: 'date' }),

  // State for incremental
  checkpoint: json('checkpoint').$type<Record<string, unknown>>(),

  error: text('error'),
  createdAt: timestamp('created_at', { mode: 'date' }).defaultNow().notNull(),
}, (t) => ({
  ixDs: index('ix_sync_jobs_ds').on(t.datasourceId),
  ixStatus: index('ix_sync_jobs_status').on(t.status),
  ixStarted: index('ix_sync_jobs_started').on(t.startedAt),
}));
```

---

## Service Layer Architecture

### Directory Structure

```
packages/
├── core/                        # Shared utilities and types
│   ├── src/
│   │   ├── types/
│   │   ├── utils/
│   │   ├── errors/
│   │   └── index.ts
│   └── package.json
├── db/                          # Database schema and client
├── ontology/                    # Ontology management service
│   ├── src/
│   │   ├── services/
│   │   │   ├── object-type.service.ts
│   │   │   ├── property-type.service.ts
│   │   │   ├── link-type.service.ts
│   │   │   └── interface.service.ts
│   │   ├── validators/
│   │   └── index.ts
│   └── package.json
├── objects/                     # Object CRUD and query service
│   ├── src/
│   │   ├── services/
│   │   │   ├── object.service.ts
│   │   │   ├── link.service.ts
│   │   │   └── query.service.ts
│   │   ├── repositories/
│   │   └── index.ts
│   └── package.json
├── actions/                     # Actions execution service
│   ├── src/
│   │   ├── services/
│   │   │   ├── action-type.service.ts
│   │   │   ├── action.service.ts
│   │   │   └── effect.service.ts
│   │   ├── executor/
│   │   │   ├── action-executor.ts
│   │   │   └── effect-applier.ts
│   │   └── index.ts
│   └── package.json
├── security/                    # Policy engine and ACL
│   ├── src/
│   │   ├── services/
│   │   │   ├── policy.service.ts
│   │   │   ├── acl.service.ts
│   │   │   └── role.service.ts
│   │   ├── engine/
│   │   │   ├── policy-compiler.ts
│   │   │   └── acl-materializer.ts
│   │   └── index.ts
│   └── package.json
├── sync/                        # Bidirectional sync
│   ├── src/
│   │   ├── ingest/
│   │   │   ├── streaming-indexer.ts
│   │   │   └── batch-indexer.ts
│   │   ├── writeback/
│   │   │   ├── outbox-publisher.ts
│   │   │   └── connector-manager.ts
│   │   └── index.ts
│   └── package.json
├── search/                      # Search and cache layer
│   ├── src/
│   │   ├── services/
│   │   │   ├── search.service.ts
│   │   │   └── cache.service.ts
│   │   ├── indexers/
│   │   └── index.ts
│   └── package.json
├── sdk/                         # SDK generator
│   ├── src/
│   │   ├── generator/
│   │   │   ├── typescript.generator.ts
│   │   │   └── openapi.generator.ts
│   │   └── index.ts
│   └── package.json
└── api/                         # HTTP API layer
    ├── src/
    │   ├── routes/
    │   ├── middleware/
    │   └── index.ts
    └── package.json
```

### Core Services

#### Objects Service

```typescript
// packages/objects/src/services/object.service.ts
import { db } from '@esch/db';
import { objects, objectValues, objectAcl, objectHistory } from '@esch/db/schema';
import { and, eq, isNull, inArray } from 'drizzle-orm';
import { ulid } from 'ulid';

export interface CreateObjectInput {
  objectTypeId: string;
  doc: Record<string, unknown>;
  sourceSystem?: string;
  sourceRecordId?: string;
}

export interface UpdateObjectInput {
  doc: Record<string, unknown>;
  merge?: boolean;  // Merge with existing doc vs replace
}

export interface ObjectContext {
  actorId: string;
  actorType: 'user' | 'system' | 'agent';
  correlationId?: string;
}

export class ObjectService {
  async create(input: CreateObjectInput, ctx: ObjectContext): Promise<string> {
    const id = ulid();
    const now = new Date();

    await db.transaction(async (tx) => {
      // Insert object
      await tx.insert(objects).values({
        id,
        objectTypeId: input.objectTypeId,
        doc: input.doc,
        validFrom: now,
        txFrom: now,
        sourceSystem: input.sourceSystem,
        sourceRecordId: input.sourceRecordId,
        createdBy: ctx.actorId,
        updatedBy: ctx.actorId,
      });

      // Insert EAV values for indexed properties
      await this.syncObjectValues(tx, id, input.objectTypeId, input.doc);

      // Record history
      await tx.insert(objectHistory).values({
        id: ulid(),
        objectId: id,
        changeType: 'create',
        afterDoc: input.doc,
        changedBy: ctx.actorId,
      });

      // Initialize ACL (default: creator has full access)
      await tx.insert(objectAcl).values({
        principalId: ctx.actorId,
        principalType: ctx.actorType,
        objectId: id,
        canRead: true,
        canWrite: true,
        canDelete: true,
      });
    });

    return id;
  }

  async update(
    objectId: string,
    input: UpdateObjectInput,
    ctx: ObjectContext
  ): Promise<void> {
    // Check write permission
    await this.requirePermission(objectId, ctx.actorId, 'write');

    const [existing] = await db
      .select()
      .from(objects)
      .where(and(eq(objects.id, objectId), isNull(objects.txTo)));

    if (!existing) {
      throw new Error('Object not found');
    }

    const newDoc = input.merge
      ? { ...existing.doc, ...input.doc }
      : input.doc;

    const now = new Date();

    await db.transaction(async (tx) => {
      // Close current version
      await tx
        .update(objects)
        .set({ txTo: now })
        .where(eq(objects.id, objectId));

      // Insert new version
      await tx.insert(objects).values({
        id: objectId,
        objectTypeId: existing.objectTypeId,
        doc: newDoc,
        validFrom: existing.validFrom,
        txFrom: now,
        sourceSystem: existing.sourceSystem,
        sourceRecordId: existing.sourceRecordId,
        createdBy: existing.createdBy,
        updatedBy: ctx.actorId,
      });

      // Update EAV values
      await this.syncObjectValues(tx, objectId, existing.objectTypeId, newDoc);

      // Record history
      await tx.insert(objectHistory).values({
        id: ulid(),
        objectId,
        changeType: 'update',
        beforeDoc: existing.doc,
        afterDoc: newDoc,
        changedFields: this.diffKeys(existing.doc as object, newDoc),
        changedBy: ctx.actorId,
      });
    });
  }

  async get(objectId: string, ctx: ObjectContext): Promise<Record<string, unknown> | null> {
    // Check read permission
    await this.requirePermission(objectId, ctx.actorId, 'read');

    const [obj] = await db
      .select()
      .from(objects)
      .where(
        and(
          eq(objects.id, objectId),
          isNull(objects.txTo),
          eq(objects.isDeleted, false)
        )
      );

    return obj?.doc as Record<string, unknown> ?? null;
  }

  async list(
    objectTypeId: string,
    ctx: ObjectContext,
    options: { limit?: number; cursor?: string } = {}
  ): Promise<{ items: Array<{ id: string; doc: Record<string, unknown> }>; nextCursor?: string }> {
    const limit = options.limit ?? 100;

    // Query with ACL join for row-level security
    const rows = await db
      .select({ id: objects.id, doc: objects.doc })
      .from(objects)
      .innerJoin(
        objectAcl,
        and(
          eq(objectAcl.objectId, objects.id),
          eq(objectAcl.principalId, ctx.actorId),
          eq(objectAcl.canRead, true)
        )
      )
      .where(
        and(
          eq(objects.objectTypeId, objectTypeId),
          isNull(objects.txTo),
          eq(objects.isDeleted, false)
        )
      )
      .limit(limit + 1);

    const hasMore = rows.length > limit;
    const items = rows.slice(0, limit).map(r => ({
      id: r.id,
      doc: r.doc as Record<string, unknown>,
    }));

    return {
      items,
      nextCursor: hasMore ? items[items.length - 1]?.id : undefined,
    };
  }

  private async requirePermission(
    objectId: string,
    principalId: string,
    permission: 'read' | 'write' | 'delete'
  ): Promise<void> {
    const permColumn = permission === 'read' ? objectAcl.canRead
      : permission === 'write' ? objectAcl.canWrite
      : objectAcl.canDelete;

    const [acl] = await db
      .select()
      .from(objectAcl)
      .where(
        and(
          eq(objectAcl.objectId, objectId),
          eq(objectAcl.principalId, principalId),
          eq(permColumn, true)
        )
      );

    if (!acl) {
      throw new Error('Permission denied');
    }
  }

  private async syncObjectValues(
    tx: any,
    objectId: string,
    objectTypeId: string,
    doc: Record<string, unknown>
  ): Promise<void> {
    // Implementation: extract indexed properties and upsert to objectValues
  }

  private diffKeys(before: object, after: object): string[] {
    const allKeys = new Set([...Object.keys(before), ...Object.keys(after)]);
    return [...allKeys].filter(
      k => JSON.stringify((before as any)[k]) !== JSON.stringify((after as any)[k])
    );
  }
}
```

#### Actions Service

```typescript
// packages/actions/src/services/action.service.ts
import { db } from '@esch/db';
import { actions, actionEffects, actionOutbox, actionTypes } from '@esch/db/schema';
import { eq } from 'drizzle-orm';
import { ulid } from 'ulid';
import { ActionExecutor } from '../executor/action-executor';

export interface ExecuteActionInput {
  actionTypeId: string;
  targetObjectId?: string;
  params: Record<string, unknown>;
}

export interface ActionContext {
  actorId: string;
  actorType: 'user' | 'system' | 'agent';
  correlationId?: string;
}

export class ActionService {
  private executor = new ActionExecutor();

  async execute(input: ExecuteActionInput, ctx: ActionContext): Promise<string> {
    const actionId = ulid();

    // Load action type
    const [actionType] = await db
      .select()
      .from(actionTypes)
      .where(eq(actionTypes.id, input.actionTypeId));

    if (!actionType) {
      throw new Error('Action type not found');
    }

    // Validate permissions
    await this.checkPermissions(actionType, ctx);

    // Validate parameters against schema
    this.validateParams(input.params, actionType.paramSchema);

    // Validate rules/preconditions
    if (actionType.rules?.preconditions) {
      await this.validatePreconditions(actionType.rules.preconditions, input, ctx);
    }

    // Execute in transaction
    await db.transaction(async (tx) => {
      // Create action record
      await tx.insert(actions).values({
        id: actionId,
        actionTypeId: input.actionTypeId,
        targetObjectId: input.targetObjectId,
        actorId: ctx.actorId,
        actorType: ctx.actorType,
        correlationId: ctx.correlationId,
        params: input.params,
        status: 'applying',
        startedAt: new Date(),
      });

      // Compute and apply effects
      const effects = await this.executor.computeEffects(actionType, input, ctx);

      for (let i = 0; i < effects.length; i++) {
        const effect = effects[i];

        // Apply effect
        await this.executor.applyEffect(tx, effect);

        // Record effect for audit/undo
        await tx.insert(actionEffects).values({
          id: ulid(),
          actionId,
          kind: effect.kind,
          ordinal: String(i),
          objectId: effect.objectId,
          linkId: effect.linkId,
          propertyTypeId: effect.propertyTypeId,
          beforeValue: effect.beforeValue,
          afterValue: effect.afterValue,
        });
      }

      // Mark action as applied
      await tx
        .update(actions)
        .set({ status: 'applied', completedAt: new Date() })
        .where(eq(actions.id, actionId));

      // Queue outbox events for side effects
      if (actionType.sideEffects?.writeback?.enabled) {
        await tx.insert(actionOutbox).values({
          id: ulid(),
          actionId,
          topic: `esch.writeback.${actionType.name}`,
          partitionKey: input.targetObjectId ?? actionId,
          payload: {
            actionId,
            actionType: actionType.name,
            targetObjectId: input.targetObjectId,
            params: input.params,
            effects: effects.map(e => ({
              kind: e.kind,
              objectId: e.objectId,
              afterValue: e.afterValue,
            })),
          },
        });
      }
    });

    return actionId;
  }

  async revert(actionId: string, ctx: ActionContext): Promise<string> {
    const [action] = await db
      .select()
      .from(actions)
      .where(eq(actions.id, actionId));

    if (!action) {
      throw new Error('Action not found');
    }

    if (action.status !== 'applied') {
      throw new Error('Action cannot be reverted');
    }

    // Load action type to check if revertible
    const [actionType] = await db
      .select()
      .from(actionTypes)
      .where(eq(actionTypes.id, action.actionTypeId));

    if (!actionType?.isRevertible) {
      throw new Error('Action type is not revertible');
    }

    // Load effects
    const effects = await db
      .select()
      .from(actionEffects)
      .where(eq(actionEffects.actionId, actionId))
      .orderBy(actionEffects.ordinal);

    // Create revert action
    const revertActionId = ulid();

    await db.transaction(async (tx) => {
      // Apply effects in reverse
      for (const effect of effects.reverse()) {
        await this.executor.revertEffect(tx, effect);
      }

      // Record revert action
      await tx.insert(actions).values({
        id: revertActionId,
        actionTypeId: action.actionTypeId,
        targetObjectId: action.targetObjectId,
        actorId: ctx.actorId,
        actorType: ctx.actorType,
        correlationId: ctx.correlationId,
        params: { revertedActionId: actionId },
        status: 'applied',
        originalActionId: actionId,
        startedAt: new Date(),
        completedAt: new Date(),
      });

      // Mark original action as reverted
      await tx
        .update(actions)
        .set({
          status: 'reverted',
          revertedAt: new Date(),
          revertedBy: ctx.actorId,
          revertActionId: revertActionId,
        })
        .where(eq(actions.id, actionId));
    });

    return revertActionId;
  }

  private async checkPermissions(
    actionType: typeof actionTypes.$inferSelect,
    ctx: ActionContext
  ): Promise<void> {
    const perms = actionType.permissions;
    if (!perms) return;

    if (perms.allowedUsers?.includes(ctx.actorId)) return;

    // Check role membership
    if (perms.allowedRoles?.length) {
      // Implementation: query role bindings
    }

    throw new Error('Permission denied');
  }

  private validateParams(
    params: Record<string, unknown>,
    schema: Record<string, unknown>
  ): void {
    // Implementation: JSON Schema validation
  }

  private async validatePreconditions(
    preconditions: Array<{ expression: string; message: string }>,
    input: ExecuteActionInput,
    ctx: ActionContext
  ): Promise<void> {
    // Implementation: evaluate precondition expressions
  }
}
```

---

## Streaming Architecture

### Ingest Pipeline

```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│   Sources    │───▶│   Redpanda   │───▶│  Streaming   │───▶│ PlanetScale  │
│  (CDC/API)   │    │   Topics     │    │   Indexer    │    │   + Redis    │
└──────────────┘    └──────────────┘    └──────────────┘    └──────────────┘
```

#### Streaming Indexer

```typescript
// packages/sync/src/ingest/streaming-indexer.ts
import { Kafka, Consumer, EachMessagePayload } from 'kafkajs';
import { db } from '@esch/db';
import { objects, objectValues, propertyInputMappings, objectTypeInputs } from '@esch/db/schema';
import { eq } from 'drizzle-orm';
import { ulid } from 'ulid';

interface IngestMessage {
  source: string;
  table: string;
  operation: 'insert' | 'update' | 'delete';
  before?: Record<string, unknown>;
  after?: Record<string, unknown>;
  timestamp: string;
}

export class StreamingIndexer {
  private consumer: Consumer;

  constructor(private kafka: Kafka) {
    this.consumer = kafka.consumer({ groupId: 'esch-indexer' });
  }

  async start(topics: string[]): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({ topics, fromBeginning: false });

    await this.consumer.run({
      eachMessage: async (payload) => {
        await this.processMessage(payload);
      },
    });
  }

  private async processMessage(payload: EachMessagePayload): Promise<void> {
    const { topic, message } = payload;
    if (!message.value) return;

    const event: IngestMessage = JSON.parse(message.value.toString());

    // Find object type input for this source/table
    const [input] = await db
      .select()
      .from(objectTypeInputs)
      .where(eq(objectTypeInputs.sourceRef, `${event.source}.${event.table}`));

    if (!input) {
      console.warn(`No mapping for ${event.source}.${event.table}`);
      return;
    }

    // Load property mappings
    const mappings = await db
      .select()
      .from(propertyInputMappings)
      .where(eq(propertyInputMappings.objectTypeInputId, input.id));

    // Transform source record to object doc
    const doc = this.transformToDoc(event.after ?? {}, mappings);

    // Generate or lookup object ID
    const objectId = this.computeObjectId(input, event.after ?? {});

    const now = new Date();

    switch (event.operation) {
      case 'insert':
      case 'update':
        await db.transaction(async (tx) => {
          await tx
            .insert(objects)
            .values({
              id: objectId,
              objectTypeId: input.objectTypeId,
              doc,
              validFrom: now,
              txFrom: now,
              sourceSystem: event.source,
              sourceRecordId: this.computeSourceRecordId(input, event.after ?? {}),
            })
            .onDuplicateKeyUpdate({
              set: {
                doc,
                updatedAt: now,
              },
            });
        });
        break;

      case 'delete':
        await db
          .update(objects)
          .set({ isDeleted: true, deletedAt: now })
          .where(eq(objects.id, objectId));
        break;
    }

    // Update Redis cache/search index
    await this.updateRedisIndex(objectId, doc);
  }

  private transformToDoc(
    sourceRecord: Record<string, unknown>,
    mappings: Array<typeof propertyInputMappings.$inferSelect>
  ): Record<string, unknown> {
    const doc: Record<string, unknown> = {};

    for (const mapping of mappings) {
      const value = sourceRecord[mapping.sourceColumn];
      if (value !== undefined) {
        // Apply transformation if configured
        doc[mapping.propertyTypeId] = mapping.transform
          ? this.applyTransform(value, mapping.transform)
          : value;
      }
    }

    return doc;
  }

  private computeObjectId(
    input: typeof objectTypeInputs.$inferSelect,
    record: Record<string, unknown>
  ): string {
    const pkMapping = input.primaryKeyMapping;
    if (pkMapping.strategy === 'direct' && pkMapping.sourceColumns.length === 1) {
      return String(record[pkMapping.sourceColumns[0]]);
    }
    // Composite key: hash the values
    const keyParts = pkMapping.sourceColumns.map(col => String(record[col]));
    return this.hashKey(keyParts.join(':'));
  }

  private computeSourceRecordId(
    input: typeof objectTypeInputs.$inferSelect,
    record: Record<string, unknown>
  ): string {
    const pkMapping = input.primaryKeyMapping;
    return pkMapping.sourceColumns.map(col => String(record[col])).join(':');
  }

  private applyTransform(value: unknown, transform: any): unknown {
    // Implementation: apply expression or lookup
    return value;
  }

  private hashKey(input: string): string {
    // Implementation: deterministic hash to ULID-like string
    return ulid();
  }

  private async updateRedisIndex(objectId: string, doc: Record<string, unknown>): Promise<void> {
    // Implementation: update Redis JSON + RediSearch index
  }
}
```

### Writeback Pipeline

```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│   Actions    │───▶│   Outbox     │───▶│   Redpanda   │───▶│   External   │
│   Service    │    │   Table      │    │   Connect    │    │   Systems    │
└──────────────┘    └──────────────┘    └──────────────┘    └──────────────┘
```

#### Outbox Publisher

```typescript
// packages/sync/src/writeback/outbox-publisher.ts
import { Kafka, Producer } from 'kafkajs';
import { db } from '@esch/db';
import { actionOutbox } from '@esch/db/schema';
import { isNull, lt, eq } from 'drizzle-orm';

export class OutboxPublisher {
  private producer: Producer;
  private running = false;

  constructor(private kafka: Kafka) {
    this.producer = kafka.producer();
  }

  async start(): Promise<void> {
    await this.producer.connect();
    this.running = true;
    this.poll();
  }

  async stop(): Promise<void> {
    this.running = false;
    await this.producer.disconnect();
  }

  private async poll(): Promise<void> {
    while (this.running) {
      try {
        await this.publishPendingMessages();
        await this.sleep(100); // Poll interval
      } catch (err) {
        console.error('Outbox publisher error:', err);
        await this.sleep(1000); // Back off on error
      }
    }
  }

  private async publishPendingMessages(): Promise<void> {
    // Fetch unpublished messages
    const messages = await db
      .select()
      .from(actionOutbox)
      .where(isNull(actionOutbox.publishedAt))
      .limit(100);

    for (const msg of messages) {
      try {
        await this.producer.send({
          topic: msg.topic,
          messages: [
            {
              key: msg.partitionKey ?? undefined,
              value: JSON.stringify(msg.payload),
              headers: {
                'x-action-id': msg.actionId,
                'x-message-id': msg.id,
              },
            },
          ],
        });

        // Mark as published
        await db
          .update(actionOutbox)
          .set({ publishedAt: new Date() })
          .where(eq(actionOutbox.id, msg.id));
      } catch (err) {
        // Record error for retry
        const attempts = parseInt(msg.publishAttempts ?? '0', 10) + 1;
        await db
          .update(actionOutbox)
          .set({
            publishAttempts: String(attempts),
            lastError: String(err),
          })
          .where(eq(actionOutbox.id, msg.id));
      }
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}
```

---

## SDK Generation

### Generator Architecture

```typescript
// packages/sdk/src/generator/typescript.generator.ts
import { db } from '@esch/db';
import { objectTypes, propertyTypes, linkTypes, actionTypes } from '@esch/db/schema';
import { eq } from 'drizzle-orm';

interface GeneratorConfig {
  outputDir: string;
  packageName: string;
}

export class TypeScriptGenerator {
  constructor(private config: GeneratorConfig) {}

  async generate(): Promise<void> {
    const types = await this.loadOntology();

    // Generate type definitions
    const typesDts = this.generateTypes(types);
    await this.writeFile('types.d.ts', typesDts);

    // Generate client
    const client = this.generateClient(types);
    await this.writeFile('client.ts', client);

    // Generate package.json
    const packageJson = this.generatePackageJson();
    await this.writeFile('package.json', packageJson);
  }

  private async loadOntology() {
    const objTypes = await db.select().from(objectTypes);
    const propTypes = await db.select().from(propertyTypes);
    const lnkTypes = await db.select().from(linkTypes);
    const actTypes = await db.select().from(actionTypes);

    return { objTypes, propTypes, lnkTypes, actTypes };
  }

  private generateTypes(ontology: any): string {
    let output = '// Generated by Esch SDK Generator\n\n';

    for (const objType of ontology.objTypes) {
      const props = ontology.propTypes.filter(
        (p: any) => p.objectTypeId === objType.id
      );

      output += `export interface ${this.pascalCase(objType.name)} {\n`;
      output += `  __objectTypeId: '${objType.id}';\n`;
      output += `  id: string;\n`;

      for (const prop of props) {
        const tsType = this.valueTypeToTs(prop.valueType);
        const optional = prop.isRequired ? '' : '?';
        output += `  ${prop.name}${optional}: ${tsType};\n`;
      }

      output += `}\n\n`;
    }

    return output;
  }

  private generateClient(ontology: any): string {
    let output = `// Generated by Esch SDK Generator
import { EschClient } from '@esch/client-core';
import * as Types from './types';

export function createClient(config: { baseUrl: string; apiKey: string }) {
  const client = new EschClient(config);
  return {
`;

    for (const objType of ontology.objTypes) {
      const name = this.camelCase(objType.name);
      const typeName = this.pascalCase(objType.name);

      output += `    ${name}: {
      get: (id: string) => client.getObject<Types.${typeName}>('${objType.id}', id),
      list: (opts?: { limit?: number; cursor?: string }) =>
        client.listObjects<Types.${typeName}>('${objType.id}', opts),
      create: (doc: Omit<Types.${typeName}, '__objectTypeId' | 'id'>) =>
        client.createObject<Types.${typeName}>('${objType.id}', doc),
      update: (id: string, doc: Partial<Types.${typeName}>) =>
        client.updateObject<Types.${typeName}>('${objType.id}', id, doc),
      delete: (id: string) => client.deleteObject('${objType.id}', id),
    },
`;
    }

    output += `  };
}
`;

    return output;
  }

  private valueTypeToTs(valueType: string): string {
    const map: Record<string, string> = {
      string: 'string',
      int: 'number',
      float: 'number',
      decimal: 'string',
      boolean: 'boolean',
      date: 'string',
      datetime: 'string',
      timestamp: 'string',
      json: 'Record<string, unknown>',
      array: 'unknown[]',
      reference: 'string',
      geopoint: '{ lat: number; lng: number }',
      vector: 'number[]',
    };
    return map[valueType] ?? 'unknown';
  }

  private pascalCase(s: string): string {
    return s.replace(/(^|_)(\w)/g, (_, __, c) => c.toUpperCase());
  }

  private camelCase(s: string): string {
    const pascal = this.pascalCase(s);
    return pascal.charAt(0).toLowerCase() + pascal.slice(1);
  }

  private generatePackageJson(): string {
    return JSON.stringify(
      {
        name: this.config.packageName,
        version: '1.0.0',
        types: './types.d.ts',
        main: './client.js',
        dependencies: {
          '@esch/client-core': '^1.0.0',
        },
      },
      null,
      2
    );
  }

  private async writeFile(name: string, content: string): Promise<void> {
    // Implementation: write to outputDir
  }
}
```

---

## Security Implementation

### Policy Engine

```typescript
// packages/security/src/engine/policy-compiler.ts

interface PolicyDefinition {
  expression: string;
  variables?: Record<string, { source: string; path: string }>;
}

interface CompiledPolicy {
  sqlPredicate: string;
  requiredJoins: string[];
}

export class PolicyCompiler {
  /**
   * Compiles a policy expression to SQL predicate.
   *
   * Example expression: "object.region == user.region AND object.confidentiality <= user.clearance"
   * Compiles to: "objects.doc->>'$.region' = :userRegion AND objects.doc->>'$.confidentiality' <= :userClearance"
   */
  compile(policy: PolicyDefinition, context: { userId: string }): CompiledPolicy {
    // Parse expression into AST
    const ast = this.parseExpression(policy.expression);

    // Transform to SQL
    const { sql, joins } = this.toSql(ast, policy.variables ?? {});

    return {
      sqlPredicate: sql,
      requiredJoins: joins,
    };
  }

  private parseExpression(expr: string): any {
    // Implementation: parse policy DSL to AST
    return {};
  }

  private toSql(ast: any, variables: Record<string, any>): { sql: string; joins: string[] } {
    // Implementation: transform AST to SQL with parameter binding
    return { sql: '1=1', joins: [] };
  }
}
```

### ACL Materializer

```typescript
// packages/security/src/engine/acl-materializer.ts
import { db } from '@esch/db';
import { objects, objectAcl, restrictedPolicies, roleBindings } from '@esch/db/schema';
import { eq, sql } from 'drizzle-orm';
import { PolicyCompiler } from './policy-compiler';

export class AclMaterializer {
  private compiler = new PolicyCompiler();

  /**
   * Materializes ACL entries for all objects of a type based on a policy.
   * Called on policy change or periodically for refresh.
   */
  async materialize(policyId: string): Promise<void> {
    const [policy] = await db
      .select()
      .from(restrictedPolicies)
      .where(eq(restrictedPolicies.id, policyId));

    if (!policy) {
      throw new Error('Policy not found');
    }

    // Get all users/groups that might be affected
    const principals = await this.getAffectedPrincipals(policy);

    for (const principal of principals) {
      // Compile policy for this principal
      const compiled = this.compiler.compile(
        policy.definition as any,
        { userId: principal.id }
      );

      // Find objects matching the policy
      const matchingObjects = await db.execute(
        sql`SELECT id FROM objects WHERE ${sql.raw(compiled.sqlPredicate)}`
      );

      // Upsert ACL entries
      for (const obj of matchingObjects as any[]) {
        await db
          .insert(objectAcl)
          .values({
            principalId: principal.id,
            principalType: principal.type,
            objectId: obj.id,
            canRead: true,
            policyId,
          })
          .onDuplicateKeyUpdate({
            set: { canRead: true, policyId },
          });
      }
    }
  }

  /**
   * Incrementally updates ACL for a single object.
   * Called when an object is created/updated.
   */
  async updateObjectAcl(objectId: string): Promise<void> {
    // Load object to get type
    const [obj] = await db.select().from(objects).where(eq(objects.id, objectId));
    if (!obj) return;

    // Find policies applicable to this object type
    // Implementation: query policies linked to object type inputs
    // For each policy, evaluate and update ACL
  }

  private async getAffectedPrincipals(policy: any): Promise<Array<{ id: string; type: string }>> {
    // Implementation: get all users/groups that the policy applies to
    return [];
  }
}
```

---

## API Layer

### REST API Routes

```typescript
// packages/api/src/routes/objects.ts
import { Hono } from 'hono';
import { ObjectService } from '@esch/objects';
import { authMiddleware } from '../middleware/auth';

export const objectsRouter = new Hono();

objectsRouter.use('*', authMiddleware());

// List objects by type
objectsRouter.get('/types/:typeId/objects', async (c) => {
  const { typeId } = c.req.param();
  const { limit, cursor } = c.req.query();
  const ctx = c.get('context');

  const service = new ObjectService();
  const result = await service.list(typeId, ctx, {
    limit: limit ? parseInt(limit, 10) : undefined,
    cursor: cursor || undefined,
  });

  return c.json(result);
});

// Get single object
objectsRouter.get('/objects/:id', async (c) => {
  const { id } = c.req.param();
  const ctx = c.get('context');

  const service = new ObjectService();
  const obj = await service.get(id, ctx);

  if (!obj) {
    return c.json({ error: 'Not found' }, 404);
  }

  return c.json(obj);
});

// Create object
objectsRouter.post('/types/:typeId/objects', async (c) => {
  const { typeId } = c.req.param();
  const body = await c.req.json();
  const ctx = c.get('context');

  const service = new ObjectService();
  const id = await service.create(
    { objectTypeId: typeId, doc: body },
    ctx
  );

  return c.json({ id }, 201);
});

// Update object
objectsRouter.patch('/objects/:id', async (c) => {
  const { id } = c.req.param();
  const body = await c.req.json();
  const ctx = c.get('context');

  const service = new ObjectService();
  await service.update(id, { doc: body, merge: true }, ctx);

  return c.json({ success: true });
});

// Execute action
objectsRouter.post('/actions', async (c) => {
  const body = await c.req.json();
  const ctx = c.get('context');

  const { ActionService } = await import('@esch/actions');
  const service = new ActionService();

  const actionId = await service.execute(
    {
      actionTypeId: body.actionTypeId,
      targetObjectId: body.targetObjectId,
      params: body.params,
    },
    ctx
  );

  return c.json({ actionId }, 201);
});
```

---

## Implementation Phases

### Phase 1: Foundation

**Deliverables:**
- Project scaffolding (monorepo with pnpm workspaces)
- PlanetScale database setup with branching workflow
- Drizzle schema + migrations
- Core CRUD operations for ontology metadata
- Basic object/link CRUD with document storage

**Key Files:**
- `packages/db/src/schema/*.ts`
- `packages/db/src/client.ts`
- `packages/ontology/src/services/*.ts`
- `packages/objects/src/services/object.service.ts`

### Phase 2: Security & Actions

**Deliverables:**
- Role-based access control
- Row-level security (Restricted Views → ACL materialization)
- Column-level security (MDO property mappings)
- Actions framework with effect tracking
- Action revert/undo capability

**Key Files:**
- `packages/security/src/engine/*.ts`
- `packages/security/src/services/*.ts`
- `packages/actions/src/services/*.ts`
- `packages/actions/src/executor/*.ts`

### Phase 3: Streaming & Sync

**Deliverables:**
- Redpanda integration
- Streaming indexer for CDC ingest
- Batch indexer for backfills
- Outbox publisher for writeback
- Connector framework for external systems

**Key Files:**
- `packages/sync/src/ingest/*.ts`
- `packages/sync/src/writeback/*.ts`
- `packages/sync/src/connectors/*.ts`

### Phase 4: Search & Caching

**Deliverables:**
- Redis JSON document cache
- RediSearch full-text index
- Query caching layer
- Graph traversal queries (BFS, shortest path)

**Key Files:**
- `packages/search/src/services/*.ts`
- `packages/search/src/indexers/*.ts`

### Phase 5: SDK & API

**Deliverables:**
- TypeScript SDK generator
- OpenAPI spec generator
- REST API server
- API documentation

**Key Files:**
- `packages/sdk/src/generator/*.ts`
- `packages/api/src/routes/*.ts`
- `packages/api/src/middleware/*.ts`

### Phase 6: Polish & Production

**Deliverables:**
- Observability (metrics, tracing, logging)
- Rate limiting and quotas
- Multi-tenancy support
- Admin UI for ontology management
- Object Explorer UI

---

## Technical Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| **Database** | PlanetScale | Managed MySQL, branching workflow, horizontal scaling |
| **ORM** | Drizzle | Type-safe, lightweight, good MySQL support |
| **Streaming** | Redpanda | Kafka-compatible, simpler ops, tiered storage |
| **Cache** | Redis Stack | JSON + RediSearch in one, familiar |
| **ID Format** | ULID | Sortable, URL-safe, no coordination needed |
| **API Framework** | Hono | Fast, lightweight, good TypeScript support |
| **Monorepo** | pnpm workspaces | Fast installs, good workspace support |
| **Object Storage** | Hybrid (doc + EAV) | Fast reads via doc, typed queries via EAV |
| **Temporality** | Bitemporal | Full audit trail, time-travel queries |

---

## Open Questions

1. **Multi-tenancy model**: Shared database with tenant column vs. separate databases per tenant?
2. **Vector search**: Embed in Redis or use dedicated vector DB (Pinecone, Weaviate)?
3. **Graph queries**: Build custom or integrate Neo4j/DGraph for complex traversals?
4. **File/media storage**: S3-compatible object storage integration approach?
5. **Real-time subscriptions**: WebSockets, SSE, or Redpanda direct consumption?

---

## References

- [Palantir Foundry Ontology Documentation](https://www.palantir.com/docs/foundry/ontology/)
- [PlanetScale Documentation](https://planetscale.com/docs)
- [Redpanda Documentation](https://docs.redpanda.com/)
- [Drizzle ORM Documentation](https://orm.drizzle.team/)
- [Redis Stack Documentation](https://redis.io/docs/stack/)
