import axios, { AxiosRequestConfig } from 'axios'
import { Readable } from 'stream'
import { WAMediaUploadFunction, WAUrlInfo } from '../Types'
import { ILogger } from './logger'
import { prepareWAMessageMedia } from './messages'
import { extractImageThumb } from './messages-media'

const THUMBNAIL_WIDTH_PX = 192
const MAX_HTML_BYTES = 2 * 1024 * 1024
const MAX_THUMBNAIL_BYTES = 5 * 1024 * 1024

export type URLGenerationOptions = {
	thumbnailWidth: number
	fetchOpts: {
		/** Timeout in ms */
		timeout: number
		proxyUrl?: string
		headers?: AxiosRequestConfig<{}>['headers']
	}
	uploadImage?: WAMediaUploadFunction
	logger?: ILogger
}

const fetchPreviewResource = async (url: string, fetchOpts: URLGenerationOptions['fetchOpts']) => {
	const controller = new AbortController()
	const timeout = setTimeout(() => controller.abort(), fetchOpts.timeout)
	const headers = new Headers()
	try {
		for (const [name, value] of Object.entries(fetchOpts.headers || {})) {
			if (value !== null && value !== undefined && value !== false) {
				headers.set(name, String(value))
			}
		}

		const response = await fetch(url, { headers, signal: controller.signal, redirect: 'follow' })
		const contentType = response.headers.get('content-type')
		if (!contentType || contentType.split(';', 1)[0].trim().toLowerCase() !== 'text/html') {
			await response.body?.cancel()
			return undefined
		}

		const contentLength = response.headers.get('content-length')
		if (contentLength && /^\d+$/.test(contentLength) && Number(contentLength) > MAX_HTML_BYTES) {
			await response.body?.cancel()
			throw new Error(`Link preview resource exceeds ${MAX_HTML_BYTES} bytes`)
		}

		const chunks: Buffer[] = []
		let size = 0
		if (response.body) {
			const reader = response.body.getReader()
			while (true) {
				const { done, value: chunk } = await reader.read()
				if (done) {
					break
				}

				size += chunk.length
				if (size > MAX_HTML_BYTES) {
					throw new Error(`Link preview resource exceeds ${MAX_HTML_BYTES} bytes`)
				}

				chunks.push(Buffer.from(chunk))
			}
		}

		return { data: Buffer.concat(chunks, size), url: response.url, contentType }
	} finally {
		controller.abort()
		clearTimeout(timeout)
	}
}

const fetchThumbnail = async (url: string, fetchOpts: URLGenerationOptions['fetchOpts']) => {
	const controller = new AbortController()
	const timeout = setTimeout(() => controller.abort(), fetchOpts.timeout)
	let stream: Readable | undefined
	try {
		const response = await axios.get<Readable>(url, { ...fetchOpts, responseType: 'stream', signal: controller.signal })
		stream = response.data
		const contentLength = response.headers['content-length']
		if (contentLength && /^\d+$/.test(String(contentLength)) && Number(contentLength) > MAX_THUMBNAIL_BYTES) {
			throw new Error(`Link preview thumbnail exceeds ${MAX_THUMBNAIL_BYTES} bytes`)
		}

		const chunks: Buffer[] = []
		let size = 0
		for await (const chunk of stream) {
			size += chunk.length
			if (size > MAX_THUMBNAIL_BYTES) {
				throw new Error(`Link preview thumbnail exceeds ${MAX_THUMBNAIL_BYTES} bytes`)
			}

			chunks.push(chunk)
		}

		return Buffer.concat(chunks, size)
	} finally {
		stream?.destroy()
		controller.abort()
		clearTimeout(timeout)
	}
}

/**
 * Given a piece of text, checks for any URL present, generates link preview for the same and returns it
 * Returns undefined if the response is not HTML or has no title. Fetch errors are propagated.
 * @param text first matched URL in text
 * @returns the URL info required to generate link preview
 */
export const getUrlInfo = async (
	text: string,
	opts: URLGenerationOptions = {
		thumbnailWidth: THUMBNAIL_WIDTH_PX,
		fetchOpts: { timeout: 3000 }
	}
): Promise<WAUrlInfo | undefined> => {
	try {
		const { getPreviewFromContent } = await import('link-preview-js')
		let previewLink = text
		if (!text.startsWith('https://') && !text.startsWith('http://')) {
			previewLink = 'https://' + previewLink
		}

		const resource = await fetchPreviewResource((opts.fetchOpts.proxyUrl || '') + previewLink, opts.fetchOpts)
		if (!resource) {
			return undefined
		}

		const info = await getPreviewFromContent({
			url: opts.fetchOpts.proxyUrl ? resource.url.replace(opts.fetchOpts.proxyUrl, '') : resource.url,
			headers: { 'content-type': resource.contentType },
			data: resource.data.toString('utf8')
		})
		if (info && 'title' in info && info.title) {
			const [image] = info.images

			const urlInfo: WAUrlInfo = {
				'canonical-url': info.url,
				'matched-text': text,
				title: info.title,
				description: info.description,
				originalThumbnailUrl: image
			}

			if (opts.uploadImage && image) {
				const thumbnail = await fetchThumbnail(image, opts.fetchOpts)
				const { imageMessage } = await prepareWAMessageMedia(
					{ image: thumbnail },
					{
						upload: opts.uploadImage,
						mediaTypeOverride: 'thumbnail-link',
						options: opts.fetchOpts
					}
				)
				urlInfo.jpegThumbnail = imageMessage?.jpegThumbnail ? Buffer.from(imageMessage.jpegThumbnail) : undefined
				urlInfo.highQualityThumbnail = imageMessage || undefined
			} else {
				try {
					if (image) {
						const thumbnail = await fetchThumbnail(image, opts.fetchOpts)
						urlInfo.jpegThumbnail = (await extractImageThumb(thumbnail, opts.thumbnailWidth)).buffer
					}
				} catch (error) {
					opts.logger?.debug({ err: error.stack, url: previewLink }, 'error in generating thumbnail')
				}
			}

			return urlInfo
		}
	} catch (error) {
		if (!error.message.includes('receive a valid')) {
			throw error
		}
	}
}
