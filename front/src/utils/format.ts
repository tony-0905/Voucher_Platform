import { IMAGE_BASE } from '@/config'

export function toImageUrl(path?: string | null): string {
  if (!path) return ''
  const trimmed = path.trim()
  if (!trimmed) return ''
  if (/^https?:\/\//.test(trimmed)) return trimmed
  const withPrefix = trimmed.startsWith('/imgs') ? trimmed : `/imgs/${trimmed.replace(/^\/+/, '')}`
  return IMAGE_BASE + withPrefix
}

export function splitImages(images?: string | null): string[] {
  if (!images) return []
  return images
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean)
}

export function firstImage(images?: string | null): string {
  const list = splitImages(images)
  return list.length ? toImageUrl(list[0]) : ''
}

export function formatScore(score?: number | null): string {
  if (score === null || score === undefined) return '暂无'
  return (score / 10).toFixed(1)
}

export function formatDistance(distance?: number | null): string {
  if (distance === null || distance === undefined) return ''
  return distance < 1000 ? `${Math.round(distance)}m` : `${(distance / 1000).toFixed(1)}km`
}

export function formatCount(count?: number | null): string {
  if (!count) return '0'
  if (count >= 10000) return `${(count / 10000).toFixed(1)}w`
  return String(count)
}

export function formatTime(time?: string | null): string {
  if (!time) return ''
  return time.replace('T', ' ').slice(0, 16)
}
