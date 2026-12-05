export interface ApiResult<T = unknown> {
  success: boolean
  errorMsg?: string
  data?: T
  total?: number
}

export interface UserDTO {
  id: number
  nickName: string
  icon: string
}

export interface UserInfo {
  userId: number
  city?: string
  introduce?: string
  fans?: number
  followee?: number
  gender?: boolean
  birthday?: string
  credits?: number
  level?: boolean
}

export interface ShopType {
  id: number
  name: string
  icon: string
  sort: number
}

export interface Shop {
  id: number
  name: string
  typeId?: number
  images?: string
  area?: string
  address?: string
  x?: number
  y?: number
  avgPrice?: number
  sold?: number
  comments?: number
  score?: number
  openHours?: string
  distance?: number
}

export interface Blog {
  id: number
  shopId?: number
  userId?: number
  title?: string
  images?: string
  content?: string
  liked?: number
  comments?: number
  createTime?: string
  updateTime?: string
  name?: string
  icon?: string
  isLike?: boolean
}

export interface ScrollResult<T> {
  list: T[]
  minTime: number
  offset: number
}

export interface Voucher {
  id: number
  shopId?: number
  title?: string
  subTitle?: string
  rules?: string
  payValue?: number
  actualValue?: number
  type?: number
  status?: number
  stock?: number
  beginTime?: string
  endTime?: string
}

export interface ChatMessage {
  id: number | string
  fromId: number
  toId: number
  content: string
  createTime?: string
  tempId?: string
}

export interface ChatFriend {
  id: number
  nickName: string
  icon: string
  online: boolean
  unread: number
}
