// #ifdef H5
export const API_BASE = '/api'
export const IMAGE_BASE = ''
// #endif
// #ifndef H5
export const API_BASE = 'http://localhost:8081'
export const IMAGE_BASE = 'http://192.168.100.101:8082'
// #endif

// #ifdef H5
export function wsUrl(token: string): string {
  return `ws://${location.host}/ws?token=${encodeURIComponent(token)}`
}
// #endif
// #ifndef H5
export function wsUrl(token: string): string {
  return `ws://localhost:8081/ws?token=${encodeURIComponent(token)}`
}
// #endif
