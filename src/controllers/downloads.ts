import {
  Body,
  Controller,
  ConflictException,
  Delete,
  Get,
  NotFoundException,
  Param,
  Patch,
  Post,
  Query,
  UseGuards,
} from '@nestjs/common';

import { MatchingHeaders } from '@/decorators/MatchingHeaders';
import { MatchingHeadersGuard } from '@/guards/MatchingHeaderGuard';
import { FileInfo } from '@/plugins/host-plugin';
import { DownloadingInfos, DownloadItem, DownloadMetadata, DownloadStatus } from '@/schemas/DownloadItem';
import { DownloadEngine } from '@/services/download-engine';

@Controller('/downloads')
@MatchingHeaders([{ headerKey: 'x-api-key', configPath: 'server.apiKey' }])
@UseGuards(MatchingHeadersGuard)
export class DownloadController {
  constructor(private readonly engine: DownloadEngine) {}

  @Get('/resolve')
  async resolve(@Query('url') url: string): Promise<FileInfo> {
    return this.engine.resolve(url);
  }

  @Post('/')
  async createDownload(@Body() item: DownloadItem): Promise<DownloadingInfos> {
    return this.engine.download(item);
  }

  @Get('/')
  listDownloads(): DownloadingInfos[] {
    return this.engine.list();
  }

  @Delete('/completed')
  clearCompleted(): { cleared: number } {
    const count = this.engine.clearCompleted();
    return { cleared: count };
  }

  @Get('/:id')
  getDownload(@Param('id') id: string): DownloadingInfos {
    const item = this.engine.get(id);
    if (!item) {
      throw new NotFoundException();
    }
    return item;
  }

  @Patch('/:id/metadata')
  updateMetadata(@Param('id') id: string, @Body() body: DownloadMetadata): DownloadingInfos {
    this.getDownload(id);
    const updated = this.engine.updateMetadata(id, body.metadata);
    if (!updated) {
      throw new ConflictException('metadata of a completed download cannot be changed');
    }
    return updated;
  }

  @Post('/:id/suspend')
  suspendDownload(@Param('id') id: string): DownloadingInfos {
    this.getDownload(id);
    const suspended = this.engine.suspend(id);
    if (!suspended) {
      throw new ConflictException('only a queued, resolving, waiting or downloading item can be suspended');
    }
    return suspended;
  }

  @Post('/:id/resume')
  resumeDownload(@Param('id') id: string): DownloadingInfos {
    this.getDownload(id);
    const resumed = this.engine.resume(id);
    if (!resumed) {
      throw new ConflictException('only a suspended item can be resumed');
    }
    return resumed;
  }

  @Post('/:id/retry')
  async retryDownload(@Param('id') id: string): Promise<DownloadingInfos> {
    this.getDownload(id);
    const retried = await this.engine.retry(id);
    if (!retried) {
      throw new ConflictException('only a failed item whose link was not registered again can be retried');
    }
    return retried;
  }

  @Delete('/:id')
  cancelDownload(@Param('id') id: string): { success: boolean } {
    const item = this.getDownload(id);
    if (item.status === DownloadStatus.Completed || item.status === DownloadStatus.Failed) {
      this.engine.remove(item.id);
    } else {
      this.engine.cancel(id);
    }
    return { success: true };
  }
}
