import { API_BASE } from '@/config'
import type { ApiResult } from '@/types'
import { clearAuth, getToken } from '@/utils/auth'

export function uploadBlogImage(filePath: string): Promise<string> {
  const header: Record<string, string> = {}
  const token = getToken()
  if (token) {
    header.authorization = token
  }

  return new Promise<string>((resolve, reject) => {
    uni.uploadFile({
      url: `${API_BASE}/upload/blog`,
      filePath,
      name: 'file',
      header,
      success: (res) => {
        if (res.statusCode === 401) {
          clearAuth()
          reject(new Error('未登录或登录已过期'))
          return
        }
        try {
          const body = JSON.parse(res.data) as ApiResult<string>
          if (body.success && body.data) {
            resolve(body.data)
          } else {
            uni.showToast({ title: body.errorMsg || '上传失败', icon: 'none' })
            reject(new Error(body.errorMsg || '上传失败'))
          }
        } catch (e) {
          reject(new Error('上传响应解析失败'))
        }
      },
      fail: (err) => {
        uni.showToast({ title: '图片上传失败', icon: 'none' })
        reject(err)
      },
    })
  })
}
