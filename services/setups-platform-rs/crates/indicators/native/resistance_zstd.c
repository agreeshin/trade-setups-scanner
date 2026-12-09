#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <zstd_errors.h>

/* Explicit parameters prevent one-shot source-size defaults from exceeding the
 * parameter set used to estimate this caller-owned workspace. No workers/dict. */
static ZSTD_compressionParameters archive_params(void) {
    ZSTD_compressionParameters p = ZSTD_getCParams(3, 0, 0);
    p.windowLog = 22;
    return p;
}

size_t setups_archive_zstd_c_size(void) {
    return ZSTD_estimateCCtxSize_usingCParams(archive_params());
}
size_t setups_archive_zstd_d_size(void) { return ZSTD_estimateDCtxSize(); }
unsigned setups_archive_zstd_error(size_t code) { return ZSTD_isError(code); }
unsigned setups_archive_zstd_small(size_t code) {
    return ZSTD_isError(code) && ZSTD_getErrorCode(code) == ZSTD_error_dstSize_tooSmall;
}
const char *setups_archive_zstd_error_name(size_t code) { return ZSTD_getErrorName(code); }

size_t setups_archive_zstd_compress(void *workspace, size_t workspace_size,
                                    const void *input, size_t input_size,
                                    void *output, size_t output_size) {
    ZSTD_CCtx *ctx = ZSTD_initStaticCCtx(workspace, workspace_size);
    size_t result;
    if (!ctx) return (size_t)0 - (size_t)ZSTD_error_memory_allocation;
    result = ZSTD_CCtx_setParameter(ctx, ZSTD_c_compressionLevel, 3);
    if (ZSTD_isError(result)) return result;
    result = ZSTD_CCtx_setCParams(ctx, archive_params());
    if (ZSTD_isError(result)) return result;
    /* setCParams is a static API; do not inherit implicit frame defaults. */
    result = ZSTD_CCtx_setParameter(ctx, ZSTD_c_contentSizeFlag, 1);
    if (ZSTD_isError(result)) return result;
    return ZSTD_compress2(ctx, output, output_size, input, input_size);
}

size_t setups_archive_zstd_decompress(void *workspace, size_t workspace_size,
                                      const void *input, size_t input_size,
                                      void *output, size_t output_size) {
    ZSTD_frameHeader header;
    size_t result = ZSTD_getFrameHeader(&header, input, input_size);
    ZSTD_DCtx *ctx;
    if (ZSTD_isError(result)) return result;
    if (result != 0 || header.frameType != ZSTD_frame ||
        header.windowSize > ((size_t)1 << 22) || header.dictID != 0 ||
        header.frameContentSize != output_size)
        return (size_t)0 - (size_t)ZSTD_error_corruption_detected;
    result = ZSTD_findFrameCompressedSize(input, input_size);
    if (ZSTD_isError(result)) return result;
    if (result != input_size)
        return (size_t)0 - (size_t)ZSTD_error_corruption_detected;
    ctx = ZSTD_initStaticDCtx(workspace, workspace_size);
    if (!ctx) return (size_t)0 - (size_t)ZSTD_error_memory_allocation;
    result = ZSTD_DCtx_setParameter(ctx, ZSTD_d_windowLogMax, 22);
    if (ZSTD_isError(result)) return result;
    return ZSTD_decompressDCtx(ctx, output, output_size, input, input_size);
}
