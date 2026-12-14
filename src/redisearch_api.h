/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#ifndef SRC_REDISEARCH_API_H_
#define SRC_REDISEARCH_API_H_

#include "redismodule.h"
#include <limits.h>
#include "fork_gc.h"
#include "rules.h"
#include "info/indexes_info.h"
#include "obfuscation/hidden.h"

#ifdef __cplusplus
extern "C" {
#endif

#define REDISEARCH_CAPI_VERSION 1

#ifdef REDISEARCH_API_EXTERN
#define MODULE_API_FUNC(T, N) extern T(*N)
#else
#define MODULE_API_FUNC(T, N) T N
#endif

typedef struct RefManager RSIndex;
typedef size_t RSFieldID;
#define RSFIELD_INVALID SIZE_MAX

typedef struct Document RSDoc;
typedef struct RSQueryNode RSQNode;
typedef struct RS_ApiIter RSResultsIterator;
typedef struct RSIdxOptions RSIndexOptions;

#define RSVALTYPE_NOTFOUND 0
#define RSVALTYPE_STRING 1
#define RSVALTYPE_DOUBLE 2

#define RSRANGE_INF (1.0 / 0.0)
#define RSRANGE_NEG_INF (-1.0 / 0.0)

#define RSLECRANGE_INF NULL
#define RSLEXRANGE_NEG_INF NULL

#define RSQNTYPE_INTERSECT 1
#define RSQNTYPE_UNION 2
#define RSQNTYPE_TOKEN 3
#define RSQNTYPE_NUMERIC 4
#define RSQNTYPE_NOT 5
#define RSQNTYPE_OPTIONAL 6
#define RSQNTYPE_GEO 7
#define RSQNTYPE_PREFX 8
#define RSQNTYPE_TAG 11
#define RSQNTYPE_FUZZY 12
#define RSQNTYPE_LEXRANGE 13

#define RSFLDTYPE_DEFAULT 0x00
#define RSFLDTYPE_FULLTEXT 0x01
#define RSFLDTYPE_NUMERIC 0x02
#define RSFLDTYPE_GEO 0x04
#define RSFLDTYPE_TAG 0x08
#define RSFLDTYPE_VECTOR 0x10
// TODO: GEOMETRY #define RSFLDTYPE_GEOMETRY 0x20

#define RSFLDOPT_NONE 0x00
#define RSFLDOPT_SORTABLE 0x01
#define RSFLDOPT_NOINDEX 0x02
#define RSFLDOPT_TXTNOSTEM 0x04
#define RSFLDOPT_TXTPHONETIC 0x08
#define RSFLDOPT_WITHSUFFIXTRIE 0x10

// This enum copies
typedef enum {
  RS_GEO_DISTANCE_INVALID = -1,
  RS_GEO_DISTANCE_KM,
  RS_GEO_DISTANCE_M,
  RS_GEO_DISTANCE_FT,
  RS_GEO_DISTANCE_MI,
} RSGeoDistance;

typedef int (*RSGetValueCallback)(void* ctx, const char* fieldName, const void* id, char** strVal,
                                  double* doubleVal);

MODULE_API_FUNC(int, RediSearch_GetCApiVersion)();

#define RSIDXOPT_DOCTBLSIZE_UNLIMITED 0x01
// Create the index with the wide schema encoding, so it can hold more than 32
// full-text fields (up to SPEC_MAX_FIELD_ID). FT.CREATE picks it on its own when
// a new index declares that many; an index must have it from its creation,
// because the inverted indexes it has already written use the narrow encoding.
// Without it, RediSearch_CreateField refuses a 33rd full-text field.
#define RSIDXOPT_WIDE_SCHEMA 0x02

#define GC_POLICY_NONE -1
#define GC_POLICY_FORK 0

struct RSIdxOptions {
  RSGetValueCallback gvcb;
  void* gvcbData;
  uint32_t flags;
  int gcPolicy;
  char **stopwords;
  int stopwordsLen;
  double score;
  const char *lang;
};

struct RSIdxField {
  HiddenString *path;
  HiddenString *name;

  int types;
  int options;

  double textWeight;
  char tagSeperator;
  int tagCaseSensitive;
};

#define RS_INFO_CURRENT_VERSION 1
#define RS_INFO_INIT_VERSION 1

typedef struct RSIdxInfo {
  uint64_t version;

  // spec params
  int gcPolicy;
  double score;
  const char *lang;

  // fields params
  struct RSIdxField *fields;
  size_t numFields;

  // stats
  size_t numDocuments;
  size_t maxDocId;
  size_t docTableSize;
  size_t sortablesSize;
  size_t docTrieSize;
  size_t numTerms;
  size_t numRecords;
  size_t invertedSize;
  size_t invertedCap;
  size_t skipIndexesSize;
  size_t scoreIndexesSize;
  size_t offsetVecsSize;
  size_t offsetVecRecords;
  size_t termsSize;
  size_t indexingFailures;

  // gc stats
  size_t totalCollected;
  size_t numCycles;
  long long totalMSRun;
  long long lastRunTimeMs;
} RSIdxInfo;

/**
 * Allocate an index options struct. This structure can be used to set global
 * options on the index prior to it being created.
 */
MODULE_API_FUNC(RSIndexOptions*, RediSearch_CreateIndexOptions)(void);

/**
 * Frees the index options previously allocated. The options are _not_ freed
 * in a call to CreateIndex()
 */
MODULE_API_FUNC(void, RediSearch_FreeIndexOptions)(RSIndexOptions*);
MODULE_API_FUNC(void, RediSearch_IndexOptionsSetGetValueCallback)
(RSIndexOptions* opts, RSGetValueCallback cb, void* ctx);
MODULE_API_FUNC(void, RediSearch_IndexOptionsSetStopwords)
(RSIndexOptions* opts, const char **stopwords, int stopwordsLen);
MODULE_API_FUNC(int, RediSearch_IndexOptionsSetScore)(RSIndexOptions*, double);
MODULE_API_FUNC(int, RediSearch_IndexOptionsSetLanguage)(RSIndexOptions*, const char *);
MODULE_API_FUNC(int, RediSearch_ValidateLanguage)(const char*);

/** Set flags modifying index creation. */
MODULE_API_FUNC(void, RediSearch_IndexOptionsSetFlags)(RSIndexOptions* opts, uint32_t flags);

MODULE_API_FUNC(RSIndex*, RediSearch_CreateIndex)
(const char *name, const RSIndexOptions* options);

MODULE_API_FUNC(void, RediSearch_DropIndex)(RSIndex*);

/**
 * Acquire a new strong reference on `sp`. The returned handle must be
 * released with RediSearch_IndexRelease when the caller is done with it.
 *
 * Returns NULL if the underlying spec has been invalidated (e.g. by a
 * concurrent RediSearch_DropIndex). This is the right primitive for
 * embedders that share an RSIndex across threads with concurrent drops:
 * each consumer holds its own clone for the duration of its operation.
 */
MODULE_API_FUNC(RSIndex*, RediSearch_IndexClone)(RSIndex* sp);

/**
 * Release a strong reference acquired by RediSearch_IndexClone (or the
 * creation-time reference returned by RediSearch_CreateIndex). When the
 * last reference is dropped, the spec is freed.
 *
 * Note: RediSearch_DropIndex remains the way to mark a spec invalid;
 * IndexRelease only drops a reference.
 */
MODULE_API_FUNC(void, RediSearch_IndexRelease)(RSIndex* sp);

/**
 * Override the default scorer name. Valid names are those of registered
 * scorers (e.g. "TFIDF", "TFIDF.DOCNORM", "BM25", "BM25STD", "DISMAX").
 *
 * Returns REDISEARCH_OK on success, REDISEARCH_ERR if `name` is unknown
 * or if extensions have not yet been initialized (i.e. before
 * RediSearch_Init).
 *
 * Effective for queries opened after the call. Existing queries
 * already in flight keep the previously-active scorer.
 */
MODULE_API_FUNC(int, RediSearch_SetDefaultScorer)(const char* name);

/**
 * Set the size of RediSearch's worker thread pool. This is the pool used
 * for VecSim TIERED background promotion and other RediSearch background
 * work.
 *
 * RediSearch's default is 0 worker threads (DEFAULT_WORKER_THREADS in
 * config.h). With 0 threads, TIERED background promotion jobs queue up
 * but never run -- vector inserts effectively stall. Any embedder using
 * TIERED MUST call this with n >= 1 before constructing a TIERED index.
 *
 * Bounded above by MAX_WORKER_THREADS (currently 16). Returns
 * REDISEARCH_ERR if `n` exceeds the maximum, REDISEARCH_OK otherwise.
 *
 * Behavior:
 *   - Called BEFORE RediSearch_Init: sets RSGlobalConfig.numWorkerThreads;
 *     the pool is created at the requested size during init.
 *   - Called AFTER RediSearch_Init: triggers a live resize. Increases
 *     take effect immediately; decreases are scheduled and apply once
 *     in-flight jobs finish.
 */
MODULE_API_FUNC(int, RediSearch_SetNumWorkerThreads)(size_t n);

/** Handle Stopwords list */
MODULE_API_FUNC(int, RediSearch_StopwordsList_Contains)(RSIndex* idx, const char *term, size_t len);
MODULE_API_FUNC(void, RediSearch_StopwordsList_Free)(char **list, size_t size);

/** Getter functions */
MODULE_API_FUNC(char **, RediSearch_IndexGetStopwords)(RSIndex*, size_t*);
MODULE_API_FUNC(double, RediSearch_IndexGetScore)(RSIndex*);
MODULE_API_FUNC(const char *, RediSearch_IndexGetLanguage)(RSIndex*);
// Whether the index has the wide schema encoding (RSIDXOPT_WIDE_SCHEMA), so it can
// take full-text fields past the 32nd.
MODULE_API_FUNC(int, RediSearch_IndexHasWideSchema)(RSIndex*);

/**
 * Create a new field in the index
 * @param idx the index
 * @param name the name of the field
 * @param ftype a mask of RSFieldType that should be supported for indexing.
 *  This also indicates the default indexing settings if not otherwise specified
 * @param fopt a mask of RSFieldOptions
 */
MODULE_API_FUNC(RSFieldID, RediSearch_CreateField)
(RSIndex* idx, const char* name, unsigned ftype, unsigned fopt);

#define RediSearch_CreateNumericField(idx, name) \
  RediSearch_CreateField(idx, name, RSFLDTYPE_NUMERIC, RSFLDOPT_NONE)
#define RediSearch_CreateTextField(idx, name) \
  RediSearch_CreateField(idx, name, RSFLDTYPE_FULLTEXT, RSFLDOPT_NONE)
#define RediSearch_CreateTagField(idx, name) \
  RediSearch_CreateField(idx, name, RSFLDTYPE_TAG, RSFLDOPT_NONE)
#define RediSearch_CreateGeoField(idx, name) \
  RediSearch_CreateField(idx, name, RSFLDTYPE_GEO, RSFLDOPT_NONE)
#define RediSearch_CreateVectorField(idx, name) \
  RediSearch_CreateField(idx, name, RSFLDTYPE_VECTOR, RSFLDOPT_NONE)
// TODO: GEOMETRY
// #define RediSearch_CreateGeometryField(idx, name) \
//   RediSearch_CreateField(idx, name, RSFLDTYPE_GEOMETRY, RSFLDOPT_NONE)

MODULE_API_FUNC(void, RediSearch_IndexExisting)(RSIndex* sp, SchemaRuleArgs* args);

MODULE_API_FUNC(void, RediSearch_TextFieldSetWeight)(RSIndex* sp, RSFieldID fs, double w);
MODULE_API_FUNC(void, RediSearch_TagFieldSetSeparator)(RSIndex* sp, RSFieldID fs, char sep);
MODULE_API_FUNC(void, RediSearch_TagFieldSetCaseSensitive)(RSIndex* sp, RSFieldID fs, int enable);

MODULE_API_FUNC(RSDoc*, RediSearch_CreateDocument)
(const void* docKey, size_t len, double score, const char* lang);
#define RediSearch_CreateDocumentSimple(s) RediSearch_CreateDocument(s, strlen(s), 1.0, NULL)
MODULE_API_FUNC(RSDoc*, RediSearch_CreateDocument2)
(const void* docKey, size_t len, RSIndex* sp, double score, const char* lang);
#define RediSearch_CreateDocument2Simple(s, sp) RediSearch_CreateDocument2(s, strlen(s), sp, NAN, NULL)

MODULE_API_FUNC(void, RediSearch_FreeDocument)(RSDoc* doc);

MODULE_API_FUNC(int, RediSearch_DeleteDocument)(RSIndex* sp, const void* docKey, size_t len);
#define RediSearch_DropDocument RediSearch_DeleteDocument
/**
 * Add a field (with value) to the document
 * @param d the document
 * @param fieldName the name of the field
 * @param s the contents of the field to be added (if numeric, the string representation)
 * @param indexAsTypes the types the field should be indexed as. Should be a
 *  bitmask of RSFieldType.
 */
MODULE_API_FUNC(void, RediSearch_DocumentAddField)
(RSDoc* d, const char *fieldname, RedisModuleString* s, unsigned indexAsTypes);

MODULE_API_FUNC(void, RediSearch_DocumentAddFieldString)
(RSDoc* d, const char *fieldname, const char* s, size_t n, unsigned indexAsTypes);
#define RediSearch_DocumentAddFieldCString(doc, fieldname, s, indexAs) \
  RediSearch_DocumentAddFieldString(doc, fieldname, s, strlen(s), indexAs)

MODULE_API_FUNC(void, RediSearch_DocumentAddFieldNumber)
(RSDoc* d, const char *fieldname, double val, unsigned indexAsTypes);

/**
 * Add geo field to a document.
 * Return REDISMODULE_ERR if longitude or latitude is out-of-range
 * otherwise, returns REDISMODULE_OK
 */
MODULE_API_FUNC(int, RediSearch_DocumentAddFieldGeo)
(RSDoc* d, const char* fieldname, double lat, double lon, unsigned indexAsTypes);

/**
 * Add a vector blob to a document for indexing as VECTOR. The bytes
 * pointed to by `vector` are copied into the document; the caller may
 * free `vector` on return.
 *
 * `nbytes` is the size of the vector in bytes. The field type and
 * dimensionality are taken from the index's schema -- this call only
 * carries the raw bytes.
 */
MODULE_API_FUNC(void, RediSearch_DocumentAddFieldVector)
(RSDoc* d, const char* fieldname, const char* vector, size_t nbytes);

/**
 * Add an array of doubles for indexing as a multi-value NUMERIC field.
 * `values` is copied into the document; caller may free it on return.
 */
MODULE_API_FUNC(void, RediSearch_DocumentAddFieldNumericArray)
(RSDoc* d, const char* fieldname, const double* values, size_t count,
 unsigned indexAsTypes);

/**
 * Add an array of C strings for indexing as a multi-value FULLTEXT or
 * TAG field. Each string is copied into the document; caller may free
 * `values` and the strings it points to on return.
 */
MODULE_API_FUNC(void, RediSearch_DocumentAddFieldStringArray)
(RSDoc* d, const char* fieldname, const char** values, size_t count,
 unsigned indexAsTypes);

/**
 * Populate the TIERED runtime fields of `params` using RediSearch's
 * own infrastructure: its workers thread pool, its submit callback,
 * and a weak reference to `sp` for liveness checks. Also allocates a
 * VecSimLogCtx tagged with `field_name` and assigns it to both the
 * outer `params->logCtx` and the primary index's logCtx.
 *
 * Preconditions:
 *   - params->algo == VecSimAlgo_TIERED
 *   - params->algoParams.tieredParams.primaryIndexParams is allocated
 *     and populated (e.g. with HNSW or SVS settings)
 *
 * Returns REDISEARCH_OK on success, REDISEARCH_ERR on a precondition
 * failure.
 *
 * After this call, `params` can be passed to
 * RediSearch_VectorFieldSetParams without further setup.
 */
MODULE_API_FUNC(int, RediSearch_VecSimTieredParams_Init)
(VecSimParams* params, RSIndex* sp, const char* field_name);

/**
 * Apply a VecSimParams to a vector field that was created with
 * RediSearch_CreateField(..., RSFLDTYPE_VECTOR, ...). Computes the
 * expected per-vector blob size from the algorithm-level params
 * (unwrapping TIERED if needed) and constructs the underlying VecSim
 * index eagerly.
 *
 * Returns REDISEARCH_OK on success, REDISEARCH_ERR if `fs` is not a
 * vector field or the algorithm is unsupported.
 *
 * Takes a deep copy of `params` (including any TIERED primaryIndexParams
 * pointer); the caller may free their copy on return.
 */
MODULE_API_FUNC(int, RediSearch_VectorFieldSetParams)
(RSIndex* sp, RSFieldID fs, const VecSimParams* params);

/**
 * Build a KNN vector query node against the given field. `vector` is
 * copied into the node; caller may free it on return. Returns NULL if
 * `field` is not a vector field on `sp`.
 */
MODULE_API_FUNC(RSQNode*, RediSearch_CreateVecSimNode)
(RSIndex* sp, const char* field, const char* vector, size_t vector_nbytes,
 size_t k);

/**
 * Override VecSim's global log callback. RediSearch registers its own
 * default at init time, which forwards to RedisModule_Log. An embedder
 * that wants VecSim diagnostics in its own logging format can install
 * a replacement here.
 *
 * Signature mirrors VecSim's logCallbackFunction:
 *   void cb(void *logCtx, const char *level, const char *message)
 *
 * `logCtx` is whatever the embedder placed in VecSimParams.logCtx for
 * the index that produced the message (set explicitly by the embedder
 * on a per-field basis when not using VecSimTieredParams_Init).
 */
typedef void (*RediSearch_VecSimLogCB)(
    void* logCtx, const char* level, const char* message);

MODULE_API_FUNC(void, RediSearch_VecSimSetLogCallback)(RediSearch_VecSimLogCB cb);

/**
 * Demote `sp`'s strong reference to a weak reference suitable for use
 * as `jobQueueCtx` in TieredIndexParams. The submit callback receives
 * this opaque pointer back and must promote it via
 * RediSearch_WeakRefPromote before running the job to verify the spec
 * is still alive.
 *
 * Returns NULL if `sp` is invalid.
 */
MODULE_API_FUNC(void*, RediSearch_IndexWeakRef)(RSIndex* sp);

/**
 * Try to promote a weak reference (obtained via RediSearch_IndexWeakRef)
 * back to a usable RSIndex*. Returns NULL if the spec has been
 * invalidated since the weak reference was taken; otherwise returns a
 * fresh strong reference. The caller MUST release the strong reference
 * with RediSearch_IndexRelease when done.
 */
MODULE_API_FUNC(RSIndex*, RediSearch_WeakRefPromote)(void* weak_ref);

/**
 * Replace document if it already exists
 */
#define REDISEARCH_ADD_REPLACE 0x01

MODULE_API_FUNC(int, RediSearch_IndexAddDocument)(RSIndex* sp, RSDoc* d, int flags, char**);
#define RediSearch_SpecAddDocument(sp, d) \
  RediSearch_IndexAddDocument(sp, d, REDISEARCH_ADD_REPLACE, NULL)

MODULE_API_FUNC(RSQNode*, RediSearch_CreateTokenNode)
(RSIndex* sp, const char* fieldName, const char* token);

MODULE_API_FUNC(RSQNode*, RediSearch_CreateNumericNode)
(RSIndex* sp, const char* field, double max, double min, int includeMax, int includeMin);

MODULE_API_FUNC(RSQNode*, RediSearch_CreateGeoNode)
(RSIndex* sp, const char* field, double lat, double lon, double radius, RSGeoDistance unitType);

MODULE_API_FUNC(RSQNode*, RediSearch_CreatePrefixNode)
(RSIndex* sp, const char* fieldName, const char* s);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateContainsNode)
(RSIndex* sp, const char* fieldName, const char* s);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateSuffixNode)
(RSIndex* sp, const char* fieldName, const char* s);

MODULE_API_FUNC(RSQNode*, RediSearch_CreateLexRangeNode)
(RSIndex* sp, const char* fieldName, const char* begin, const char* end, int includeBegin,
 int includeEnd);

MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagNode)(RSIndex* sp, const char* field);
// Used as children of Tag
MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagTokenNode)
(RSIndex* sp, const char* token);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagPrefixNode)
(RSIndex* sp, const char* s);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagContainsNode)
(RSIndex* sp, const char* s);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagSuffixNode)
(RSIndex* sp, const char* s);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateTagLexRangeNode)
(RSIndex* sp, const char* fieldName, const char* begin, const char* end, int includeBegin,
 int includeEnd);

MODULE_API_FUNC(RSQNode*, RediSearch_CreateIntersectNode)(RSIndex* sp, int exact);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateUnionNode)(RSIndex* sp);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateEmptyNode)(RSIndex* sp);
MODULE_API_FUNC(RSQNode*, RediSearch_CreateNotNode)(RSIndex* sp);
MODULE_API_FUNC(void, RediSearch_QueryNodeFree)(RSQNode* qn);

MODULE_API_FUNC(void, RediSearch_QueryNodeAddChild)(RSQNode*, RSQNode*);
MODULE_API_FUNC(void, RediSearch_QueryNodeClearChildren)(RSQNode*);
MODULE_API_FUNC(RSQNode*, RediSearch_QueryNodeGetChild)(const RSQNode*, size_t);
MODULE_API_FUNC(size_t, RediSearch_QueryNodeNumChildren)(const RSQNode*);

MODULE_API_FUNC(int, RediSearch_QueryNodeType)(RSQNode* qn);
MODULE_API_FUNC(int, RediSearch_QueryNodeGetFieldMask)(RSQNode* qn);

MODULE_API_FUNC(RSResultsIterator*, RediSearch_GetResultsIterator)(RSQNode* qn, RSIndex* sp);

/**
 * Same as RediSearch_GetResultsIterator, but enforces a per-query
 * deadline of `timeout_ms` milliseconds from now. The deadline is
 * propagated into the search context's time field, which the trie /
 * numeric / VecSim iterators consult while reading.
 *
 * timeout_ms == 0 disables enforcement (same behavior as the no-timeout
 * variant).
 */
MODULE_API_FUNC(RSResultsIterator*, RediSearch_GetResultsIteratorWithTimeout)
  (RSQNode* qn, RSIndex* sp, uint64_t timeout_ms);

MODULE_API_FUNC(void, RediSearch_SetCriteriaTesterThreshold)(size_t num);

MODULE_API_FUNC(const char*, RediSearch_HiddenStringGet)(const HiddenString* hs);

/**
 * Return an iterator over the results of the specified query string
 * @param sp the index
 * @param s the query string
 * @param n the length of the string
 * @param[out] error if not-NULL, will be set to the error message, if there is a
 *  problem parsing the query
 * @return an iterator over the results, or NULL if no iterator can be had
 *  (see err, or no results).
 */
MODULE_API_FUNC(RSResultsIterator*, RediSearch_IterateQuery)
(RSIndex* sp, const char* s, size_t n, char** err);

/**
 * Same as RediSearch_IterateQuery, but enforces a per-query deadline of
 * `timeout_ms` milliseconds from now. The deadline is propagated into the
 * search context's time field, which the trie / numeric / VecSim iterators
 * consult while reading.
 *
 * timeout_ms == 0 disables enforcement (same behavior as the no-timeout
 * variant).
 */
MODULE_API_FUNC(RSResultsIterator*, RediSearch_IterateQueryWithTimeout)
(RSIndex* sp, const char* s, size_t n, uint64_t timeout_ms, char** err);

/**
 * Return an iterator over the results of the specified query string
 * @param sp the index
 * @param s the query string
 * @param n the length of the string
 * @param dialect dialect version to be used for parsing the query
 * @param[out] error if not-NULL, will be set to the error message, if there is a
 *  problem parsing the query
 * @return an iterator over the results, or NULL if no iterator can be had
 *  (see err, or no results).
 */
MODULE_API_FUNC(RSResultsIterator*, RediSearch_IterateQueryWithDialect)
(RSIndex* sp, const char* s, size_t n, unsigned int dialect, char** err);

MODULE_API_FUNC(int, RediSearch_DocumentExists)
(RSIndex* sp, const void* docKey, size_t len);

MODULE_API_FUNC(const void*, RediSearch_ResultsIteratorNext)
(RSResultsIterator* iter, RSIndex* sp, size_t* len);

MODULE_API_FUNC(void, RediSearch_ResultsIteratorFree)(RSResultsIterator* iter);

MODULE_API_FUNC(void, RediSearch_ResultsIteratorReset)(RSResultsIterator* iter);

MODULE_API_FUNC(double, RediSearch_ResultsIteratorGetScore)(const RSResultsIterator* it);

MODULE_API_FUNC(void, RediSearch_IndexOptionsSetGCPolicy)(RSIndexOptions* options, int policy);

MODULE_API_FUNC(size_t, RediSearch_MemUsage)(RSIndex* sp);

MODULE_API_FUNC(size_t, RediSearch_TotalMemUsage)(void);

MODULE_API_FUNC(TotalIndexesInfo, RediSearch_TotalInfo)(void);

MODULE_API_FUNC(InfoGCStats, RediSearch_GC_total)(void);

/**
 * Return an info struct
 * @param sp the index
 * @param info a pointer to RSIdxInfo struct with `.version = RS_INFO_CURRENT`
 */
MODULE_API_FUNC(int, RediSearch_IndexInfo)(RSIndex* sp, RSIdxInfo *info);
MODULE_API_FUNC(void, RediSearch_IndexInfoFree)(RSIdxInfo *info);

#define RS_XAPIFUNC(X)               \
  X(GetCApiVersion)                  \
  X(CreateIndexOptions)              \
  X(IndexOptionsSetGetValueCallback) \
  X(IndexOptionsSetFlags)            \
  X(IndexOptionsSetScore)            \
  X(IndexOptionsSetLanguage)         \
  X(ValidateLanguage)                \
  X(FreeIndexOptions)                \
  X(CreateIndex)                     \
  X(DropIndex)                       \
  X(IndexClone)                      \
  X(IndexRelease)                    \
  X(SetDefaultScorer)                \
  X(SetNumWorkerThreads)             \
  X(IndexGetStopwords)               \
  X(StopwordsList_Contains)          \
  X(StopwordsList_Free)              \
  X(IndexGetScore)                   \
  X(IndexGetLanguage)                \
  X(IndexHasWideSchema)              \
  X(CreateField)                     \
  X(TextFieldSetWeight)              \
  X(TagFieldSetSeparator)            \
  X(CreateDocument)                  \
  X(CreateDocument2)                 \
  X(DeleteDocument)                  \
  X(DocumentAddField)                \
  X(DocumentAddFieldNumber)          \
  X(DocumentAddFieldString)          \
  X(DocumentAddFieldVector)          \
  X(DocumentAddFieldNumericArray)    \
  X(DocumentAddFieldStringArray)     \
  X(VecSimTieredParams_Init)         \
  X(VectorFieldSetParams)            \
  X(CreateVecSimNode)                \
  X(VecSimSetLogCallback)            \
  X(IndexWeakRef)                    \
  X(WeakRefPromote)                  \
  X(IndexAddDocument)                \
  X(CreateTokenNode)                 \
  X(CreateNumericNode)               \
  X(CreatePrefixNode)                \
  X(CreateContainsNode)              \
  X(CreateSuffixNode)                \
  X(CreateLexRangeNode)              \
  X(CreateTagNode)                   \
  X(CreateTagTokenNode)              \
  X(CreateTagPrefixNode)             \
  X(CreateTagContainsNode)           \
  X(CreateTagSuffixNode)             \
  X(CreateTagLexRangeNode)           \
  X(CreateIntersectNode)             \
  X(CreateUnionNode)                 \
  X(CreateNotNode)                   \
  X(QueryNodeAddChild)               \
  X(QueryNodeClearChildren)          \
  X(QueryNodeGetChild)               \
  X(QueryNodeNumChildren)            \
  X(QueryNodeFree)                   \
  X(QueryNodeType)                   \
  X(QueryNodeGetFieldMask)           \
  X(GetResultsIterator)              \
  X(GetResultsIteratorWithTimeout)   \
  X(ResultsIteratorNext)             \
  X(ResultsIteratorFree)             \
  X(ResultsIteratorReset)            \
  X(IterateQuery)                    \
  X(IterateQueryWithTimeout)         \
  X(IterateQueryWithDialect)         \
  X(ResultsIteratorGetScore)         \
  X(IndexOptionsSetGCPolicy)         \
  X(MemUsage)                        \
  X(IndexInfo)                       \
  X(IndexInfoFree)                   \
  X(SetCriteriaTesterThreshold)

#define REDISEARCH_MODULE_INIT_FUNCTION(name)                                  \
  if (RedisModule_GetApi("RediSearch_" #name, ((void**)&RediSearch_##name))) { \
    rv__ = REDISMODULE_ERR;                                                    \
    goto rsfunc_init_end__;                                                    \
  }

#ifdef REDISEARCH_API_EXTERN
/**
 * This is implemented as a macro rather than a function so that the inclusion of this
 * header file does not automatically require the symbols to be defined above.
 *
 * We are making use of special GCC statement-expressions `({...})`. This is also
 * supported by clang.
 *
 * This function should not be used if RediSearch is compiled as a
 * static library. In this case, the functions are actually properly
 * linked.
 */
#define RediSearch_Initialize()                                  \
  ({                                                             \
    int rv__ = REDISMODULE_OK;                                   \
    RS_XAPIFUNC(REDISEARCH_MODULE_INIT_FUNCTION);                \
    if (RediSearch_GetCApiVersion() > REDISEARCH_CAPI_VERSION) { \
      rv__ = REDISMODULE_ERR;                                    \
    }                                                            \
  rsfunc_init_end__:;                                            \
    rv__;                                                        \
  })

#define REDISEARCH__API_INIT_NULL(s) __typeof__(RediSearch_##s) RediSearch_##s = NULL;
#define REDISEARCH_API_INIT_SYMBOLS() RS_XAPIFUNC(REDISEARCH__API_INIT_NULL)
#else
#define REDISEARCH_API_INIT_SYMBOLS()
#define RediSearch_Initialize()
#endif

/**
 * Export the C API to be dynamically discoverable by other modules.
 * This is an internal function
 */
int RediSearch_ExportCapi(RedisModuleCtx* ctx);

#define REDISEARCH_INIT_MODULE 0x01
#define REDISEARCH_INIT_LIBRARY 0x02
int RediSearch_Init(RedisModuleCtx* ctx, int mode);
#ifdef __cplusplus
}
#endif
#endif /* SRC_REDISEARCH_API_H_ */
