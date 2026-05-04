<?php

namespace App\Jobs;

use App\Models\Keyword;
use App\Models\KeywordLibrary;
use App\Models\KnowledgeBase;
use App\Models\Title;
use App\Models\TitleLibrary;
use App\Models\UrlImportJob;
use App\Models\UrlImportJobLog;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Http;
use Throwable;

class ProcessUrlImportJob implements ShouldQueue
{
    use Queueable;

    public int $tries = 1;

    public int $timeout = 300;

    public function __construct(
        public readonly int $jobId
    ) {}

    public function handle(): void
    {
        $job = UrlImportJob::query()->find($this->jobId);
        if (! $job || $job->status !== 'queued') {
            return;
        }

        $job->update([
            'status' => 'running',
            'current_step' => 'running',
            'progress_percent' => 10,
            'started_at' => now(),
            'error_message' => '',
        ]);
        $this->log('info', '开始处理导入任务');

        try {
            $options = json_decode((string) $job->options_json, true);
            if (! is_array($options)) {
                $options = [];
            }
            $outputs = $options['outputs'] ?? ['knowledge', 'keywords', 'titles', 'images'];
            if (! is_array($outputs)) {
                $outputs = ['knowledge', 'keywords', 'titles', 'images'];
            }

            $rawHtml = (string) Http::timeout(30)->get($job->url)->body();
            $text = $this->extractText($rawHtml);
            if ($text === '') {
                throw new \RuntimeException('页面内容为空或无法解析。');
            }

            $saved = $this->persistOutputs(
                content: $text,
                sourceUrl: (string) $job->url,
                projectName: (string) ($options['project_name'] ?? ''),
                outputs: $outputs
            );

            $job->update([
                'status' => 'completed',
                'current_step' => 'completed',
                'progress_percent' => 100,
                'finished_at' => now(),
                'result_json' => json_encode([
                    'summary' => mb_substr($text, 0, 300),
                    'knowledge' => $saved['knowledge_name'] !== '' ? ('已写入知识库：'.$saved['knowledge_name']) : '',
                    'keywords' => $saved['keyword_library_name'] !== '' ? ('已写入关键词库：'.$saved['keyword_library_name']) : '',
                    'titles' => $saved['title_library_name'] !== '' ? ('已写入标题库：'.$saved['title_library_name']) : '',
                    'images' => $saved['images_note'],
                    'job_id' => $job->id,
                    'url' => $job->url,
                    'saved' => $saved,
                ], JSON_UNESCAPED_UNICODE),
            ]);
            $this->log('info', '导入任务处理完成并已落库');
        } catch (Throwable $e) {
            $job->update([
                'status' => 'failed',
                'current_step' => 'failed',
                'finished_at' => now(),
                'error_message' => $e->getMessage(),
            ]);
            $this->log('error', '导入任务失败: '.$e->getMessage());
            throw $e;
        }
    }

    private function log(string $level, string $message): void
    {
        UrlImportJobLog::query()->create([
            'job_id' => $this->jobId,
            'level' => $level,
            'message' => $message,
        ]);
    }

    private function extractText(string $html): string
    {
        $noScript = preg_replace('/<script\b[^>]*>.*?<\/script>/is', ' ', $html) ?? '';
        $noStyle = preg_replace('/<style\b[^>]*>.*?<\/style>/is', ' ', $noScript) ?? '';
        $text = strip_tags($noStyle);
        $text = html_entity_decode($text, ENT_QUOTES | ENT_HTML5, 'UTF-8');
        $text = preg_replace('/\s+/u', ' ', $text) ?? '';

        return trim($text);
    }

    /**
     * @param  array<int,string>  $outputs
     * @return array<string,mixed>
     */
    private function persistOutputs(string $content, string $sourceUrl, string $projectName, array $outputs): array
    {
        $ts = now()->format('Ymd-His');
        $baseName = trim($projectName) !== '' ? trim($projectName) : ('URL导入-'.$ts);
        $keywords = $this->extractKeywords($content, 20);
        $titles = $this->extractTitles($content, 20);

        return DB::transaction(function () use ($outputs, $baseName, $sourceUrl, $content, $keywords, $titles): array {
            $saved = [
                'knowledge_name' => '',
                'keyword_library_name' => '',
                'title_library_name' => '',
                'images_note' => '',
            ];

            if (in_array('knowledge', $outputs, true)) {
                $kbName = $baseName.'-知识库';
                $kb = KnowledgeBase::query()->create([
                    'name' => $kbName,
                    'description' => '来源: '.$sourceUrl,
                    'content' => $content,
                    'character_count' => mb_strlen($content),
                    'file_type' => 'text',
                    'word_count' => str_word_count($content),
                ]);
                $saved['knowledge_name'] = (string) $kb->name;
            }

            if (in_array('keywords', $outputs, true)) {
                $klName = $baseName.'-关键词库';
                $kl = KeywordLibrary::query()->create([
                    'name' => $klName,
                    'description' => '来源: '.$sourceUrl,
                    'keyword_count' => 0,
                ]);
                foreach ($keywords as $kw) {
                    Keyword::query()->create([
                        'library_id' => (int) $kl->id,
                        'keyword' => $kw,
                    ]);
                }
                $kl->update(['keyword_count' => count($keywords)]);
                $saved['keyword_library_name'] = (string) $kl->name;
            }

            if (in_array('titles', $outputs, true)) {
                $tlName = $baseName.'-标题库';
                $tl = TitleLibrary::query()->create([
                    'name' => $tlName,
                    'description' => '来源: '.$sourceUrl,
                    'title_count' => 0,
                    'generation_type' => 'manual',
                ]);
                foreach ($titles as $title) {
                    Title::query()->create([
                        'library_id' => (int) $tl->id,
                        'title' => $title,
                        'keyword' => $keywords[0] ?? '',
                        'is_ai_generated' => false,
                    ]);
                }
                $tl->update(['title_count' => count($titles)]);
                $saved['title_library_name'] = (string) $tl->name;
            }

            if (in_array('images', $outputs, true)) {
                $saved['images_note'] = '当前版本仅落库文本类素材，图片自动采集尚未启用。';
                $this->log('info', $saved['images_note']);
            }

            return $saved;
        });
    }

    /**
     * @return array<int,string>
     */
    private function extractKeywords(string $content, int $limit): array
    {
        preg_match_all('/[\p{Han}A-Za-z0-9_-]{2,30}/u', $content, $matches);
        $tokens = $matches[0] ?? [];
        $freq = [];
        foreach ($tokens as $token) {
            $token = mb_strtolower(trim($token));
            if ($token === '' || mb_strlen($token) < 2) {
                continue;
            }
            $freq[$token] = ($freq[$token] ?? 0) + 1;
        }
        arsort($freq);

        return array_slice(array_keys($freq), 0, $limit);
    }

    /**
     * @return array<int,string>
     */
    private function extractTitles(string $content, int $limit): array
    {
        $sentences = preg_split('/[。！？!?;\n\r]+/u', $content) ?: [];
        $out = [];
        foreach ($sentences as $line) {
            $line = trim($line);
            if ($line === '' || mb_strlen($line) < 8) {
                continue;
            }
            $out[] = mb_substr($line, 0, 60);
            if (count($out) >= $limit) {
                break;
            }
        }

        return array_values(array_unique($out));
    }
}
