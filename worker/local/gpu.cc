// Fixed-function CUDA bridge. No device addresses, kernels or file names
// supplied by the guest cross this interface. Matrices are row-major f32.
#include <cuda_runtime.h>
#include <cublas_v2.h>
#include <cstdio>

struct Buffer {
    float* data = nullptr;
    ~Buffer() { if (data) cudaFree(data); }
};
struct Blas {
    cublasHandle_t handle = nullptr;
    ~Blas() { if (handle) cublasDestroy(handle); }
};
extern "C" const char* multiply(int rows, int width, int cols, const float* a,
                                  const float* b, float* out, char* name) {
    if (rows < 1 || rows > 256 || width < 1 || width > 256 || cols < 1 || cols > 256)
        return "invalid shape";
    cudaDeviceProp p{};
#define CHECK(expr) do { cudaError_t rc = (expr); if (rc != cudaSuccess) return cudaGetErrorString(rc); } while (0)
    CHECK(cudaGetDeviceProperties(&p, 0));
    std::snprintf(name, 256, "%s", p.name);
    Buffer x, y, z;
    Blas blas;
    size_t xs = rows * width * sizeof(float), ys = width * cols * sizeof(float);
    size_t zs = rows * cols * sizeof(float);
    CHECK(cudaMalloc(&x.data, xs));
    CHECK(cudaMalloc(&y.data, ys));
    CHECK(cudaMalloc(&z.data, zs));
    CHECK(cudaMemcpy(x.data, a, xs, cudaMemcpyHostToDevice));
    CHECK(cudaMemcpy(y.data, b, ys, cudaMemcpyHostToDevice));
    if (cublasCreate(&blas.handle) != CUBLAS_STATUS_SUCCESS) return "cuBLAS initialization failed";
    const float one = 1, zero = 0;
    // cuBLAS is column-major. Compute (AB)^T = B^T A^T.
    if (cublasSgemm(blas.handle, CUBLAS_OP_N, CUBLAS_OP_N, cols, rows, width,
                    &one, y.data, cols, x.data, width, &zero, z.data, cols) != CUBLAS_STATUS_SUCCESS)
        return "cuBLAS multiplication failed";
    CHECK(cudaMemcpy(out, z.data, zs, cudaMemcpyDeviceToHost));
    return nullptr;
}
