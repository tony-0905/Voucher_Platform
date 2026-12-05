import { API_BASE } from '@/config'
import type { ApiResult } from '@/types'
import { clearAuth, getToken } from './auth'

type HttpMethod = 'GET' | 'POST' | 'PUT' | 'DELETE'

export interface RequestOptions {
  url: string
  method?: HttpMethod
  data?: Record<string, unknown>
  header?: Record<string, string>
  loading?: boolean
  redirectOn401?: boolean
}

export function request<T>(options: RequestOptions): Promise<T> {
  const header: Record<string, string> = { ...(options.header || {}) }
  const token = getToken()
  if (token) {
    header.authorization = token
  }

  if (options.loading) {
    uni.showLoading({ title: '加载中...', mask: true })
  }

  return new Promise<T>((resolve, reject) => {
    uni.request({
      url: API_BASE + options.url,
      method: options.method || 'GET',
      data: options.data,
      header,
      success: (res) => {
        if (res.statusCode === 401) {
          clearAuth()
          if (options.redirectOn401 !== false) {
            uni.showToast({ title: '请先登录', icon: 'none' })
            setTimeout(() => uni.reLaunch({ url: '/pages/login/index' }), 600)
          }
          reject(new Error('未登录或登录已过期'))
          return
        }
        if (res.statusCode !== 200) {
          uni.showToast({ title: `请求失败(${res.statusCode})`, icon: 'none' })
          reject(new Error(`HTTP ${res.statusCode}`))
          return
        }
        const body = res.data as unknown as ApiResult<T>
        if (!body || body.success !== true) {
          const message = body?.errorMsg || '操作失败'
          uni.showToast({ title: message, icon: 'none' })
          reject(new Error(message))
          return
        }
        resolve(body.data as T)
      },
      fail: (err) => {
        uni.showToast({ title: '网络异常，请检查后端服务', icon: 'none' })
        reject(err)
      },
      complete: () => {
        if (options.loading) {
          uni.hideLoading()
        }
      },
    })
  })
}
