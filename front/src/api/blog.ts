import { request } from '@/utils/request'
import type { Blog, ScrollResult, UserDTO } from '@/types'

export function getHotBlogs(current = 1) {
  return request<Blog[]>({ url: `/blog/hot?current=${current}` })
}

export function getBlogById(id: number) {
  return request<Blog>({ url: `/blog/${id}` })
}

export function likeBlog(id: number) {
  return request<unknown>({ url: `/blog/like/${id}`, method: 'PUT' })
}

export function getMyBlogs(current = 1) {
  return request<Blog[]>({ url: `/blog/of/me?current=${current}` })
}

export function getBlogsOfUser(userId: number, current = 1) {
  return request<Blog[]>({ url: `/blog/of/user?id=${userId}&current=${current}` })
}

export function getBlogLikes(id: number) {
  return request<UserDTO[]>({ url: `/blog/likes/${id}` })
}

export function publishBlog(data: { shopId: number; title: string; images: string; content: string }) {
  return request<number>({ url: '/blog', method: 'POST', data })
}

// 注意：后端在无数据时 data 会返回字符串 "你关注的用户没有发博客！"
export function getFollowFeed(lastId: number, offset = 0) {
  return request<ScrollResult<Blog> | string>({
    url: `/blog/of/follow?lastId=${lastId}&offset=${offset}`,
  })
}
