import type { UserDTO } from '@/types'

const TOKEN_KEY = 'hmdp_token'
const USER_KEY = 'hmdp_user'

export function getToken(): string {
  return uni.getStorageSync(TOKEN_KEY) || ''
}

export function setToken(token: string): void {
  uni.setStorageSync(TOKEN_KEY, token)
}

export function getCachedUser(): UserDTO | null {
  const raw = uni.getStorageSync(USER_KEY)
  return raw ? (raw as UserDTO) : null
}

export function setCachedUser(user: UserDTO): void {
  uni.setStorageSync(USER_KEY, user)
}

export function isLoggedIn(): boolean {
  return !!getToken()
}

export function clearAuth(): void {
  uni.removeStorageSync(TOKEN_KEY)
  uni.removeStorageSync(USER_KEY)
}
